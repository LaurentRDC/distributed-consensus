(ns raft-register.core
  "Jepsen test for the register service (see ../node).

  Random reads, writes and compare-and-swaps are issued against keys"
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info]]
            [jepsen [checker :as checker]
                    [cli :as cli]
                    [client :as client]
                    [control :as c]
                    [db :as db]
                    [generator :as gen]
                    [independent :as independent]
                    [nemesis :as nemesis]
                    [os :as os]
                    [tests :as tests]]
            [jepsen.checker.timeline :as timeline]
            [jepsen.control.util :as cu]
            [jepsen.lazyfs :as lazyfs] ;; testing file durability >:D
            [jepsen.nemesis.combined :as nc]
            [knossos.model :as model])
  (:import (java.io BufferedReader InputStreamReader PrintWriter)
           (java.net ConnectException InetSocketAddress Socket)))

;; Settings -------------------------------------------------------------------

(def raft-port 4000)
(def gateway-port 9000)

(def nemesis-interval "Seconds each fault lasts, then seconds of recovery" 5)
(def ops-per-second "Per client thread" 10)
(def ops-per-register 40)

;; The service on each node ---------------------------------------------------

(def dir "/var/lib/register")
(def binary "/opt/register/register-node")
(def logfile "/var/log/register-node.log")
(def pidfile "/var/run/register-node.pid")
(def lazy (lazyfs/lazyfs (str dir "/data")))

(def lazyfs-process "Pattern matching the LazyFS process" "build/lazyfs")

(defn stall-disk!
  []
  (c/su (cu/grepkill! :stop lazyfs-process))
  :stalled)

(defn resume-disk!
  []
  (c/su (cu/grepkill! :cont lazyfs-process))
  :resumed)

(defn db
  "Starts, kills and pauses the register service on a node."
  []
  (reify
    db/DB
    (setup! [this test node]
      (info node "starting register-node")
      (c/su (c/exec :mkdir :-p dir))
      (lazyfs/mount! lazy)
      (db/start! this test node))

    (teardown! [this test node]
      (info node "tearing down register-node")
      (db/kill! this test node)
      ;; Not lazyfs/umount!, which doesn't seem to work in CI
      (when (lazyfs/mounted? lazy)
        (c/su (c/exec :umount :-l (:dir lazy))))
      (c/su (c/exec :rm :-rf dir logfile)))

    db/Process
    (start! [_ test node]
      (c/su
       (apply cu/start-daemon!
              {:logfile logfile, :pidfile pidfile, :chdir dir}
              binary
              "--host" (name node)
              "--port" (str raft-port)
              "--gateway-port" (str gateway-port)
              "--data-dir" (str dir "/data")
              ;; every other node is a peer
              (mapcat (fn [other] ["--peer" (str other ":" raft-port)])
                      (remove #{node} (:nodes test))))))

    (kill! [_ test node]
      (c/su (cu/stop-daemon! binary pidfile))
      ;; The process can't be killed if the disk is stalled
      (resume-disk!)
      ;; Every kill is a power loss (Not mounted yet when tearing down.)
      (when (lazyfs/mounted? lazy)
        (lazyfs/lose-unfsynced-writes! lazy)))

    db/Pause
    (pause! [_ test node]
      (c/su (cu/grepkill! :stop "register-node")))

    (resume! [_ test node]
      (c/su (cu/grepkill! :cont "register-node")))

    db/LogFiles
    (log-files [_ test node]
      [logfile])))

;; Client ---------------------------------------------------------------------

;; Modeling of requests and responses to/from the gateway.
;; I miss sum types :(
;;
;;   {:request :read,  :key k}
;;   {:request :write, :key k, :value v}
;;   {:request :cas,   :key k, :expected a, :new b}
;;
;;   {:status :ok,    :reply :acknowledged}
;;   {:status :ok,    :reply :read, :value v-or-nil}
;;   {:status :fail,  :reason :compare-mismatch | :no-session}
;;   {:status :info,  :reason :timeout | :no-leader | :expired-session | :internal-error}
;;   {:status :error, :reason :bad-request}

(defn request->line
  [{:keys [request key value expected new]}]
  (case request
    :read  (str "r " key)
    :write (str "w " key " " value)
    :cas   (str "cas " key " " expected " " new)))

(defn line->response
  [line]
  (let [[status detail] (str/split line #" ")]
    (case status
      "ok"    (cond (nil? detail)    {:status :ok, :reply :acknowledged}
                    (= "nil" detail) {:status :ok, :reply :read, :value nil}
                    :else            {:status :ok, :reply :read, :value (parse-long detail)})
      "fail"  {:status :fail, :reason (if detail (keyword detail) :compare-mismatch)}
      "info"  {:status :info, :reason (keyword detail)}
      "error" {:status :error, :reason (keyword detail)})))

;; Every request uses its own connection because then there's nothing to
;; repair when a node was killed.
(defn request!
  [node request]
  (with-open [sock (Socket.)]
    (.connect sock (InetSocketAddress. ^String (name node) (int gateway-port)) 5000)
    ;; The gateway request timeout is 2 s. Wait a bit longer than that.
    (.setSoTimeout sock 5000)
    (let [out (PrintWriter. (.getOutputStream sock) true)
          in  (BufferedReader. (InputStreamReader. (.getInputStream sock)))]
      (.println out ^String (request->line request))
      (line->response (or (.readLine in) (throw (java.io.EOFException. "connection closed")))))))

(def highest-key
  "The highest register used so far"
  (atom 0))

(defrecord Client [node]
  client/Client
  (open! [this test node]
    (assoc this :node node))

  (setup! [this test]
    ;; Wait for a leader to be elected, so that the test doesn't begin with a
    ;; flurry of failed operations.
    (loop [attempts 60]
      (when-not (try (= :ok (:status (request! node {:request :read, :key -1})))
                     (catch java.io.IOException _ false))
        (when (zero? attempts)
          (throw (ex-info "cluster did not become available" {:node node})))
        (Thread/sleep 1000)
        (recur (dec attempts)))))

  (invoke! [this test op]
    (let [[k v] (:value op)
          ;; A read changes nothing: if it fails, we can say so definitively.
          ;; A write that fails may or may not have happened.
          unknown (if (= :read (:f op)) :fail :info)
          request (case (:f op)
                    :read  {:request :read, :key k}
                    :write {:request :write, :key k, :value v}
                    :cas   (let [[old new] v] {:request :cas, :key k, :expected old, :new new}))]
      (swap! highest-key max k)
      (try
        (let [{:keys [status value reason]} (request! node request)]
          (case status
            :ok   (assoc op :type :ok
                         :value (if (= :read (:f op))
                                  ;; :absent instead of nil because Knossos accepts a read of nil for some reason
                                  (independent/tuple k (or value :absent))
                                  (:value op)))
            :fail (cond-> (assoc op :type :fail)
                    (not= :compare-mismatch reason) (assoc :error reason))
            (assoc op :type unknown :error reason)))
        (catch ConnectException _
          ;; The request never left this machine. Don't spin on a node that is
          ;; down, or all of the operations of this thread are used up at once.
          (Thread/sleep 200)
          (assoc op :type :fail :error :connection-refused))
        (catch java.io.IOException e
          (assoc op :type unknown :error (or (.getMessage e) :io-error))))))

  (teardown! [this test])
  (close! [this test]))

;; Workload -------------------------------------------------------------------

(defn r   [_ _] {:type :invoke, :f :read,  :value nil})
(defn w   [_ _] {:type :invoke, :f :write, :value (rand-int 5)})
(defn cas [_ _] {:type :invoke, :f :cas,   :value [(rand-int 5) (rand-int 5)]})

(def final-read
  "Read issued by every client thread once the cluster has healed."
  {:type :invoke, :f :read, :value (independent/tuple 0 nil), :final? true})

(defn read-back
  []
  (let [asked (atom false)]
    (fn []
      (when (compare-and-set! asked false true)
        (map (fn [k] {:type :invoke, :f :read, :value (independent/tuple k nil)})
             (range (inc @highest-key)))))))

(defn recovery-checker
  "Check that after everything has been healed, every node can serve a read again."
  []
  (reify checker/Checker
    (check [_ test history _opts]
      (let [nodes  (vec (:nodes test))
            ;; Process p talks to node (p mod node-count), also after crashes
            served (->> history
                        (filter #(and (:final? %) (= :ok (:type %))))
                        (map #(nodes (mod (:process %) (count nodes))))
                        set)
            down   (vec (remove served nodes))]
        {:valid?            (empty? down)
         :unavailable-nodes down}))))

;; Nemesis --------------------------------------------------------------------

(defn disk-package
  "Stalls and resumes the disk of some nodes."
  [db]
  {:nemesis
   (reify
     nemesis/Reflection
     (fs [_] #{:stall-disk :resume-disk})

     nemesis/Nemesis
     (setup! [this test] this)
     (invoke! [this test op]
       (let [f (case (:f op)
                 :stall-disk  stall-disk!
                 :resume-disk resume-disk!)]
         (assoc op :value (c/on-nodes test
                                      (nc/db-nodes test db (:value op))
                                      (fn [_ _] (f))))))
     (teardown! [this test]))})

(def packet-behaviors
  [{:delay {}}
   {:delay {:time :200ms, :jitter :100ms}}
   {:loss {}}
   {:delay {}, :reorder {}, :duplicate {}}
   {:rate {}}])

(def faults
  {:packet    [(fn [] {:type :info, :f :start-packet
                       :value [(rand-nth [:one :minority :majority :all])
                               (rand-nth packet-behaviors)]})
               {:type :info, :f :stop-packet}]
   :disk      [(fn [] {:type :info, :f :stall-disk
                       :value (rand-nth [:one :minority :majority :all])})
               {:type :info, :f :resume-disk, :value :all}]
   :partition [(fn [] {:type :info, :f :start-partition
                       :value (rand-nth [:one :majority :majorities-ring])})
               {:type :info, :f :stop-partition}]
   :kill      [(fn [] {:type :info, :f :kill
                       :value (rand-nth [:one :minority :majority :all])})
               {:type :info, :f :start, :value :all}]
   :pause     [(fn [] {:type :info, :f :pause
                       :value (rand-nth [:one :minority :majority])})
               {:type :info, :f :resume, :value :all}]})

(defn nemesis-schedule
  [enabled]
  (let [enabled (vec (filter faults enabled))]
    (when (seq enabled)
      (for [fault (repeatedly #(rand-nth enabled))
            :let [[inject heal] (faults fault)]
            op [(inject) (gen/sleep nemesis-interval) heal (gen/sleep nemesis-interval)]]
        op))))

(def heal-everything
  [{:type :info, :f :stop-partition}
   {:type :info, :f :stop-packet}
   {:type :info, :f :resume-disk, :value :all}
   {:type :info, :f :resume, :value :all}
   {:type :info, :f :start, :value :all}])

;; Test -----------------------------------------------------------------------

(defn register-test
  "Builds a test from command-line options."
  [opts]
  (let [db (db)
        ;; Only the nemeses needed here: nc/nemesis-package would also set up
        ;; clock and file corruption faults, which download and compile programs
        ;; on every node.
        nemesis-opts {:db db, :faults (:faults opts)}]
    (merge tests/noop-test
           opts
           {:name      (str "raft-register " (str/join "," (map name (sort (:faults opts)))))
            :os        os/noop   ; the node image already contains everything
            :db        db
            :client    (Client. nil)
            :nemesis   (:nemesis (nc/compose-packages [(nc/partition-package nemesis-opts)
                                                       (nc/packet-package nemesis-opts)
                                                       (nc/db-package nemesis-opts)
                                                       (disk-package db)]))
            :checker   (checker/compose
                        {:stats      (checker/stats)
                         :exceptions (checker/unhandled-exceptions)
                         :recovery   (recovery-checker)
                         :linear     (independent/checker
                                      (checker/compose
                                       {:linearizable (checker/linearizable
                                                       {:model     (model/cas-register :absent)
                                                        :algorithm :wgl})
                                        :timeline     (timeline/html)}))})
            :generator (gen/phases
                        (->> (independent/concurrent-generator
                              5 (range)
                              ;; Short histories per register: checking
                              ;; linearizability gets expensive quickly
                              (fn [_] (gen/limit ops-per-register (gen/mix [r w cas]))))
                             (gen/stagger (/ ops-per-second))
                             (gen/nemesis (nemesis-schedule (:faults opts)))
                             (gen/time-limit (:time-limit opts)))
                        (gen/log "Healing cluster")
                        (gen/nemesis heal-everything)
                        (gen/sleep 10)
                        (gen/log "Checking that every node serves requests again")
                        (gen/time-limit
                         30
                         (gen/clients
                          (gen/each-thread
                           (gen/until-ok (gen/delay 1 (gen/repeat final-read))))))
                        (gen/log "Reading back every register")
                        ;; We use read-back to notice data losses
                        (gen/time-limit 30 (gen/clients (read-back))))})))

(def cli-opts
  [[nil "--faults FAULTS" "Faults to inject, among partition, packet, kill, pause and disk"
    :default #{:partition :packet :kill :pause :disk}
    :default-desc "partition,packet,kill,pause,disk"
    :parse-fn #(set (map keyword (str/split % #",")))]])

(defn -main [& args]
  (cli/run! (merge (cli/single-test-cmd {:test-fn register-test, :opt-spec cli-opts})
                   (cli/serve-cmd))
            args))
