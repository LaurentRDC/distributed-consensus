(defproject raft-register "0.1.0"
  :description "Jepsen test for the raft-consensus register example"
  :license {:name "BSD-3-Clause"}
  :main raft-register.core
  :dependencies [[org.clojure/clojure "1.12.0"]
                 [jepsen "0.3.16"]]
  :jvm-opts ["-Djava.awt.headless=true"])
