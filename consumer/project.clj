(defproject kafka-demo-consumer "1.0.0"
  :description "Kafka request-reply consumer (Collatz responder)"
  :url "https://example.com/trspo-mkr"
  :dependencies [[org.clojure/clojure "1.11.4"]
                 [org.apache.kafka/kafka-clients "3.7.0"]
                 [org.slf4j/slf4j-nop "1.7.36"]]
  :main consumer.core
  :aot :all
  :uberjar-name "app.jar")
