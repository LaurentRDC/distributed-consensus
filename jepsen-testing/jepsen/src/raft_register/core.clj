(ns raft-register.core
  "Jepsen test for the register service (see ../node).

  Random reads, writes and compare-and-sets are issued against independent
  registers, while a nemesis partitions the network, kills and pauses nodes. The
  resulting history must be linearizable, and every node must serve requests
  again once the cluster has been healed."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info]]
            [jepsen [checker :as checker]
                    [cli :as cli]
                    [client :as client]
                    [control :as c]
                    [db :as db]
                    [generator :as gen]
                    [independent :as independent]
                    [os :as os]
                    [tests :as tests]]
            [jepsen.checker.timeline :as timeline]
            [jepsen.control.util :as cu]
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

(defn db
  "Starts, kills and pauses the register service on a node."
  []
  (reify
    db/DB
    (setup! [this test node]
      (info node "starting register-node")
      (c/su (c/exec :mkdir :-p dir))
      (db/start! this test node))

    (teardown! [this test node]
      (info node "tearing down register-node")
      (db/kill! this test node)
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
      (c/su (cu/stop-daemon! binary pidfile)))

    db/Pause
    (pause! [_ test node]
      (c/su (cu/grepkill! :stop "register-node")))

    (resume! [_ test node]
      (c/su (cu/grepkill! :cont "register-node")))

    db/LogFiles
    (log-files [_ test node]
      [logfile])))

;; Client ---------------------------------------------------------------------

(defn request!
  "Sends one line to the gateway of a node, and returns the words of its reply.
  Every request uses its own connection: that is cheap, and there is nothing to
  repair when a node was killed in the meantime."
  [node line]
  (with-open [sock (Socket.)]
    (.connect sock (InetSocketAddress. ^String (name node) (int gateway-port)) 5000)
    ;; The gateway gives up on a request after 2 s. Wait a bit longer than that.
    (.setSoTimeout sock 5000)
    (let [out (PrintWriter. (.getOutputStream sock) true)
          in  (BufferedReader. (InputStreamReader. (.getInputStream sock)))]
      (.println out ^String line)
      (str/split (or (.readLine in) (throw (java.io.EOFException. "connection closed")))
                 #" "))))

(defrecord Client [node]
  client/Client
  (open! [this test node]
    (assoc this :node node))

  (setup! [this test]
    ;; Wait for a leader to be elected, so that the test doesn't begin with a
    ;; flurry of failed operations.
    (loop [attempts 60]
      (when-not (try (= "ok" (first (request! node "r -1")))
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
          line    (case (:f op)
                    :read  (str "r " k)
                    :write (str "w " k " " v)
                    :cas   (let [[old new] v] (str "cas " k " " old " " new)))]
      (try
        (let [[status detail] (request! node line)]
          (case status
            "ok"   (assoc op :type :ok
                          :value (if (= :read (:f op))
                                   (independent/tuple k (when-not (= "nil" detail)
                                                          (parse-long detail)))
                                   (:value op)))
            "fail" (assoc op :type :fail)
            ;; "info REASON": the gateway doesn't know what happened
            (assoc op :type unknown :error (keyword detail))))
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
  "Read issued by every client thread once the cluster has been healed."
  {:type :invoke, :f :read, :value (independent/tuple 0 nil), :final? true})

(defn recovery-checker
  "Linearizability can't tell a cluster that is slow from one that is dead:
  requests that fail are simply not in the history. After everything has been
  healed, every node must be able to serve a read again."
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

(def faults
  "Each fault that can be injected: how to inject it, and the operation that
  heals it. The operations are understood by jepsen.nemesis.combined."
  {:partition [(fn [] {:type :info, :f :start-partition
                       :value (rand-nth [:one :majority :majorities-ring])})
               {:type :info, :f :stop-partition}]
   :kill      [(fn [] {:type :info, :f :kill
                       :value (rand-nth [:one :minority :majority :all])})
               {:type :info, :f :start, :value :all}]
   :pause     [(fn [] {:type :info, :f :pause
                       :value (rand-nth [:one :minority :majority])})
               {:type :info, :f :resume, :value :all}]})

(defn nemesis-schedule
  "Endlessly: inject one of the enabled faults, wait, heal it, wait again.
  (jepsen.nemesis.combined mixes injections and heals at random, which can leave
  most of the cluster dead for the whole test.)"
  [enabled]
  (let [enabled (vec (filter faults enabled))]
    (when (seq enabled)
      (for [fault (repeatedly #(rand-nth enabled))
            :let [[inject heal] (faults fault)]
            op [(inject) (gen/sleep nemesis-interval) heal (gen/sleep nemesis-interval)]]
        op))))

(def heal-everything
  [{:type :info, :f :stop-partition}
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
                                                       (nc/db-package nemesis-opts)]))
            :checker   (checker/compose
                        {:stats      (checker/stats)
                         :exceptions (checker/unhandled-exceptions)
                         :recovery   (recovery-checker)
                         :linear     (independent/checker
                                      (checker/compose
                                       {:linearizable (checker/linearizable
                                                       {:model     (model/cas-register)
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
                           (gen/until-ok (gen/delay 1 (gen/repeat final-read)))))))})))

(def cli-opts
  [[nil "--faults FAULTS" "Faults to inject, among partition, kill and pause"
    :default #{:partition :kill :pause}
    :default-desc "partition,kill,pause"
    :parse-fn #(set (map keyword (str/split % #",")))]])

(defn -main [& args]
  (cli/run! (merge (cli/single-test-cmd {:test-fn register-test, :opt-spec cli-opts})
                   (cli/serve-cmd))
            args))
