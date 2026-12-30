(defproject raft-register "0.1.0"
  :description "Jepsen test for the raft-consensus register example"
  :license {:name "BSD-3-Clause"}
  :main raft-register.core
  :dependencies [[org.clojure/clojure "1.12.0"]
                 [jepsen "0.3.16"]]
  ;; There have been a few instances where Jepsen needs
  ;; more heap to analyze a particularly gnarly history. Since the
  ;; default in CI is 4GB (1/4 of 16GB), -Xm8g increases to 8GB
  :jvm-opts ["-Djava.awt.headless=true" "-Xmx8g"])
