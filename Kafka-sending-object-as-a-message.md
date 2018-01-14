# Kafka sending object as a message

Kafka lets us publish and subscribe to streams of records and the records can be of any type, it can be JSON, String, POJO, etc. Kafka gives user the ability to creates our own serializer  and deserializer so that we can transmit different data type using it.

Note: check out (https://github.com/CACSPC/operr-v3-base/wiki/How-to-use-the-Kafka) to use Kafka in Operr Project

## Serialization and Deserialization

Serialization is the process of converting an object into a stream of bytes and that bytes is used for transmission. Kafka stores and transmit these bytes of array in its queue. Deserialization is the process of converting bytes of array (that converted by serialization) into the desired data type.

To create serializer class we need to implement __org.apache.kafka.common.serialization.Serializer__ interface

```
public class UserSerializer implements Serializer<User> {
    private final Logger logger = LoggerFactory.getLogger(UserSerializer.class);

    public void configure(Map<String, ?> map, boolean b) {

    }

    public byte[] serialize(String s, User user) {
        if (null == user) {
            return null;
        }
        Gson gson = new GsonBuilder().create();

        return gson.toJson(user).getBytes();
    }

    public void close() {
    }
}
```

Similarly to create deserializer class we need to implemt __org.apache.kafka.common.serialization.Deserializer__ interface.

```
public class UserDeserializer implements Deserializer<User> {
    private final Logger logger = LoggerFactory.getLogger(UserDeserializer.class);

    public void configure(Map<String, ?> map, boolean b) {

    }

    public User deserialize(String s, byte[] value) {
        logger.info("deserialize message: " + new String(value));
        if (null == value) {
            return null;
        }

        Gson gson = new GsonBuilder().create();
        User user = gson.fromJson(new String(value), User.class);
        logger.info("deserialize bidding:"+user);

        return user;
    }

    public void close() {

    }
}
```

## Producer and Consumer

To use above serializer we need to register this properties:

```
props.put("value.serializer", "com.example.kafka.serializers.UserSerializer");
```

Using this property in producer will be:

```
try (Producer<String, User> producer = new KafkaProducer<>(props)) {
   producer.send(new ProducerRecord<String, User>("MyTopic", user));
   System.out.println("Message " + user.toString() + " sent !!");
} catch (Exception e) {
   e.printStackTrace();
}
```

Similarly for deserializer we need to register this property:

```
props.put("value.deserializer", "com.example.kafka.deserializer.UserDeserializer");
```

And consumer will be :

```
try (KafkaConsumer<String, User> consumer = new KafkaConsumer<>(props)) {
    consumer.subscribe(Collections.singletonList(topic));
    while (true) {
        ConsumerRecords<String, User> messages = consumer.poll(100);
        for (ConsumerRecord<String, User> message : messages) {
          System.out.println("Message received " + message.value().toString());
        }
    }
} catch (Exception e) {
    e.printStackTrace();
}
```
