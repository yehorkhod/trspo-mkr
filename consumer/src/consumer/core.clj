(ns consumer.core
  (:require [clojure.string :as str])
  (:import [org.apache.kafka.clients.admin AdminClient AdminClientConfig NewTopic]
           [org.apache.kafka.clients.consumer ConsumerConfig ConsumerRecord KafkaConsumer]
           [org.apache.kafka.clients.producer KafkaProducer ProducerConfig ProducerRecord]
           [org.apache.kafka.common.header Header]
           [org.apache.kafka.common.header.internals RecordHeader]
           [org.apache.kafka.common.serialization StringDeserializer StringSerializer]
           [java.time Duration]
           [java.util Properties]
           [java.util.concurrent ExecutionException])
  (:gen-class))

(def ^:const BOOTSTRAP-SERVERS "kafka:29092")
(def ^:const REQUEST-TOPIC     "demo-requests")
(def ^:const RESPONSE-TOPIC    "demo-responses")
(def ^:const GROUP-ID          "demo-responder-group")

(defn ^Properties ->props [m]
  (let [p (Properties.)]
    (doseq [[k v] m] (.put p k v))
    p))

(defn collatz-steps
  "Number of steps in the Collatz sequence starting from n until it reaches 1."
  ^long [^long n0]
  (loop [n     n0
         steps 0]
    (if (<= n 1)
      steps
      (recur (if (even? n) (quot n 2) (inc (* 3 n)))
             (inc steps)))))

(defn avg-collatz-steps
  "Average step count of Collatz sequences for every integer in [start..finish]."
  ^double [^long start ^long finish]
  (let [a (max 1 (min start finish))
        b (max start finish)
        cnt (inc (- b a))
        total (loop [n   a
                     sum 0]
                (if (> n b)
                  sum
                  (recur (inc n) (+ sum (collatz-steps n)))))]
    (double (/ total cnt))))

(defn ensure-topics! []
  (let [admin (AdminClient/create
                (->props {AdminClientConfig/BOOTSTRAP_SERVERS_CONFIG BOOTSTRAP-SERVERS}))]
    (try
      (-> admin
          (.createTopics [(NewTopic. REQUEST-TOPIC  (int 1) (short 1))
                          (NewTopic. RESPONSE-TOPIC (int 1) (short 1))])
          .all
          .get)
      (catch ExecutionException _))
    (.close admin)))

(defn -main [& _]
  (ensure-topics!)
  (let [consumer (KafkaConsumer.
                   (->props
                     {ConsumerConfig/BOOTSTRAP_SERVERS_CONFIG        BOOTSTRAP-SERVERS
                      ConsumerConfig/GROUP_ID_CONFIG                 GROUP-ID
                      ConsumerConfig/AUTO_OFFSET_RESET_CONFIG        "earliest"
                      ConsumerConfig/KEY_DESERIALIZER_CLASS_CONFIG   (.getName StringDeserializer)
                      ConsumerConfig/VALUE_DESERIALIZER_CLASS_CONFIG (.getName StringDeserializer)}))
        producer (KafkaProducer.
                   (->props
                     {ProducerConfig/BOOTSTRAP_SERVERS_CONFIG      BOOTSTRAP-SERVERS
                      ProducerConfig/KEY_SERIALIZER_CLASS_CONFIG   (.getName StringSerializer)
                      ProducerConfig/VALUE_SERIALIZER_CLASS_CONFIG (.getName StringSerializer)}))]
    (.subscribe consumer [REQUEST-TOPIC])
    (println (format "Чекаю запитів у '%s'. Ctrl+C — вихід." REQUEST-TOPIC))
    (flush)

    (loop []
      (let [records (.poll consumer (Duration/ofSeconds 1))]
        (doseq [^ConsumerRecord req records]
          (let [[s f]   (str/split (.value req) #",")
                start   (Long/parseLong (str/trim s))
                finish  (Long/parseLong (str/trim f))
                _       (println (format "<- Отримано запит: start=%d finish=%d" start finish))
                avg     (avg-collatz-steps start finish)
                avg-str (format "%.2f" avg)
                reply   (ProducerRecord. RESPONSE-TOPIC nil avg-str)
                ^Header h (.lastHeader (.headers req) "correlation-id")]
            ;; Echo the request's correlation-id back so the producer can match it.
            (when h
              (.add (.headers reply)
                    (RecordHeader. "correlation-id" ^bytes (.value h))))
            (.. producer (send reply) (get))
            (println (format "-> Надіслано відповідь: avgSteps=%s" avg-str))
            (flush)))
        (recur)))))
