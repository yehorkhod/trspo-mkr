(ns producer.core
  (:import [org.apache.kafka.clients.admin AdminClient AdminClientConfig NewTopic]
           [org.apache.kafka.clients.consumer ConsumerConfig ConsumerRecord KafkaConsumer]
           [org.apache.kafka.clients.producer KafkaProducer ProducerConfig ProducerRecord]
           [org.apache.kafka.common.header Header]
           [org.apache.kafka.common.header.internals RecordHeader]
           [org.apache.kafka.common.serialization StringDeserializer StringSerializer]
           [java.nio.charset StandardCharsets]
           [java.time Duration]
           [java.util Properties UUID]
           [java.util.concurrent ExecutionException])
  (:gen-class))

(def ^:const BOOTSTRAP-SERVERS "kafka:29092")
(def ^:const REQUEST-TOPIC     "demo-requests")
(def ^:const RESPONSE-TOPIC    "demo-responses")
(def ^:const START             10)
(def ^:const FINISH            100)
(def ^:const REPLY-TIMEOUT-MS  30000)

(defn ^Properties ->props [m]
  (let [p (Properties.)]
    (doseq [[k v] m] (.put p k v))
    p))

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
  (let [correlation-id (str (UUID/randomUUID))]
    (ensure-topics!)

    ;; Subscribe to the response topic BEFORE sending the request so the broker
    ;; has assigned a partition by the time the reply lands.
    (let [consumer (KafkaConsumer.
                     (->props
                       {ConsumerConfig/BOOTSTRAP_SERVERS_CONFIG        BOOTSTRAP-SERVERS
                        ConsumerConfig/GROUP_ID_CONFIG                 (str "producer-" (UUID/randomUUID))
                        ConsumerConfig/AUTO_OFFSET_RESET_CONFIG        "latest"
                        ConsumerConfig/KEY_DESERIALIZER_CLASS_CONFIG   (.getName StringDeserializer)
                        ConsumerConfig/VALUE_DESERIALIZER_CLASS_CONFIG (.getName StringDeserializer)}))]
      (.subscribe consumer [RESPONSE-TOPIC])
      (.poll consumer (Duration/ofSeconds 2))

      (let [producer (KafkaProducer.
                       (->props
                         {ProducerConfig/BOOTSTRAP_SERVERS_CONFIG      BOOTSTRAP-SERVERS
                          ProducerConfig/KEY_SERIALIZER_CLASS_CONFIG   (.getName StringSerializer)
                          ProducerConfig/VALUE_SERIALIZER_CLASS_CONFIG (.getName StringSerializer)}))
            value  (str START "," FINISH)
            record (ProducerRecord. REQUEST-TOPIC nil value)]
        (.add (.headers record)
              (RecordHeader. "correlation-id"
                             (.getBytes correlation-id StandardCharsets/UTF_8)))
        (.. producer (send record) (get))
        (.close producer))

      (println (format "-> Запит надіслано: start=%d finish=%d (id=%s)"
                       START FINISH correlation-id))
      (flush)

      ;; Poll until we see a reply with our correlation-id, or timeout.
      (let [deadline (+ (System/currentTimeMillis) REPLY-TIMEOUT-MS)]
        (loop []
          (if (>= (System/currentTimeMillis) deadline)
            (println "!! Відповідь не прийшла за" (quot REPLY-TIMEOUT-MS 1000) "сек.")
            (let [records (.poll consumer (Duration/ofSeconds 1))
                  match   (some (fn [^ConsumerRecord r]
                                  (let [^Header h (.lastHeader (.headers r) "correlation-id")
                                        reply-id  (when h (String. ^bytes (.value h)
                                                                   StandardCharsets/UTF_8))]
                                    (when (= reply-id correlation-id) r)))
                                records)]
              (if match
                (println (format "<- Отримано відповідь: avgSteps=%s"
                                 (.value ^ConsumerRecord match)))
                (recur)))))))

    (println "Готово. Контейнер живе. Ctrl+C / docker stop — вихід.")
    (flush)
    (Thread/sleep Long/MAX_VALUE)))
