文档和API版本号1.2.2  项目中目前使用1.1.4
文档地址汇总
http://docs.spring.io/spring-kafka/docs
1.2.2HTML版
http://docs.spring.io/spring-kafka/docs/1.2.2.RELEASE/reference/html/
GITHUB
https://github.com/spring-projects/spring-kafka
SPRING官方
https://projects.spring.io/spring-kafka

Spring for Apache Kafka

Authors
Gary Russell , Artem Bilan
1.2.2.RELEASE

Copyright © 2016-2017 Pivotal Software Inc.
Copies of this document may be made for your own use and for distribution to others, provided that you do not charge any fee for such copies and further provided that each copy contains this Copyright Notice, whether distributed in print or electronically.

1引言
    spring对APACHE KAFKA项目应用了核心SPRING概念到基于kafka的消息解决系统的发展中。我们提供了一个“模板”，作为发送消息的高度抽象。我们也提供了消息驱动的POJOS支持。
2新特性
2.1 1.2 1.1区别
This version uses the 0.10.2.x client.

2.2 1.1 1.0区别
2.2.1 Kafka客户端
该版本使用了Apache Kafka 0.10.0.x or 0.10.1.x 客户端。

2.2.2 批量监听器
监听器能被配置于接收全部从consumer.poll()操作中读取的批量消息，而不是一次接受一个。

2.2.3 Null Payloads

Null payloads are used to "delete" keys when using log compaction.

2.2.4 初始偏移
当明确分区时，你能为消费者组配置跟当前位置相关的初始位移，而不是绝对值或相对于当前的相对偏移量。

2.2.5 Seek
现在您可以查找每个主题/分区的位置。当使用组管理时，这可以用来设置初始化时的初始位置，而KAFKA则分配分区。当检测到空闲容器时，也可以在应用程序执行的任意点上查找。有关更多信息，请参见“寻求特定偏移量”一节。

3介绍
参考文档的第一部分是对SPRING-KAFKA的高级概述和底层概念以及部分代码段以帮助你尽快使用。
3.1 急速概览
3.1.1 介绍
这是一个5分钟的指导教你如何开始使用S-K
准备工作：安装和运行KAFKA，然后下载S-K JAR和相关依赖-最简单的方式是使用MAVEN或GRADLE构建

```
<dependency>
  <groupId>org.springframework.kafka</groupId>
  <artifactId>spring-kafka</artifactId>
  <version>1.2.2.RELEASE</version>
</dependency>
```

```
compile 'org.springframework.kafka:spring-kafka:1.2.2.RELEASE'
```

兼容性
- kafka 0.10.2.0
- 4.3.7版本spring测试通过，但估计之前版本也能运行
- 基于注解的监听器需要4.1及更高版本spring
- 至少需要java7


非常非常快的开始
使用JAVA发送和接收消息

```
@Test
public void testAutoCommit() throws Exception {
    logger.info("Start auto");
    ContainerProperties containerProps = new ContainerProperties("topic1", "topic2");
    final CountDownLatch latch = new CountDownLatch(4);
    containerProps.setMessageListener(new MessageListener<Integer, String>() {

        @Override
        public void onMessage(ConsumerRecord<Integer, String> message) {
            logger.info("received: " + message);
            latch.countDown();
        }

    });
    KafkaMessageListenerContainer<Integer, String> container = createContainer(containerProps);
    container.setBeanName("testAuto");
    container.start();
    Thread.sleep(1000); // wait a bit for the container to start
    KafkaTemplate<Integer, String> template = createTemplate();
    template.setDefaultTopic(topic1);
    template.sendDefault(0, "foo");
    template.sendDefault(2, "bar");
    template.sendDefault(0, "baz");
    template.sendDefault(2, "qux");
    template.flush();
    assertTrue(latch.await(60, TimeUnit.SECONDS));
    container.stop();
    logger.info("Stop auto");

}
```


```
private KafkaMessageListenerContainer<Integer, String> createContainer(
                        ContainerProperties containerProps) {
    Map<String, Object> props = consumerProps();
    DefaultKafkaConsumerFactory<Integer, String> cf =
                            new DefaultKafkaConsumerFactory<Integer, String>(props);
    KafkaMessageListenerContainer<Integer, String> container =
                            new KafkaMessageListenerContainer<>(cf, containerProps);
    return container;
}

private KafkaTemplate<Integer, String> createTemplate() {
    Map<String, Object> senderProps = senderProps();
    ProducerFactory<Integer, String> pf =
              new DefaultKafkaProducerFactory<Integer, String>(senderProps);
    KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
    return template;
}

private Map<String, Object> consumerProps() {
    Map<String, Object> props = new HashMap<>();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
    props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "100");
    props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "15000");
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, IntegerDeserializer.class);
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    return props;
}

private Map<String, Object> senderProps() {
    Map<String, Object> props = new HashMap<>();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    props.put(ProducerConfig.RETRIES_CONFIG, 0);
    props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
    props.put(ProducerConfig.LINGER_MS_CONFIG, 1);
    props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, IntegerSerializer.class);
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
    return props;
}
```

使用JAVA代码进行配置
一个小例子

```
@Autowired
private Listener listener;

@Autowired
private KafkaTemplate<Integer, String> template;

@Test
public void testSimple() throws Exception {
    template.send("annotated1", 0, "foo");
    template.flush();
    assertTrue(this.listener.latch1.await(10, TimeUnit.SECONDS));
}

@Configuration
@EnableKafka
public class Config {

    @Bean
    ConcurrentKafkaListenerContainerFactory<Integer, String>
                        kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<Integer, String> factory =
                                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        return factory;
    }

    @Bean
    public ConsumerFactory<Integer, String> consumerFactory() {
        return new DefaultKafkaConsumerFactory<>(consumerConfigs());
    }

    @Bean
    public Map<String, Object> consumerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafka.getBrokersAsString());
        ...
        return props;
    }

    @Bean
    public Listener listener() {
        return new Listener();
    }

    @Bean
    public ProducerFactory<Integer, String> producerFactory() {
        return new DefaultKafkaProducerFactory<>(producerConfigs());
    }

    @Bean
    public Map<String, Object> producerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafka.getBrokersAsString());
        ...
        return props;
    }

    @Bean
    public KafkaTemplate<Integer, String> kafkaTemplate() {
        return new KafkaTemplate<Integer, String>(producerFactory());
    }

}
```

```
public class Listener {

    private final CountDownLatch latch1 = new CountDownLatch(1);

    @KafkaListener(id = "foo", topics = "annotated1")
    public void listen1(String foo) {
        this.latch1.countDown();
    }

}
```
使用spring-boot更快一步
下面基于spring-boot的代码发生了3个消息给一个主题，接收了他们，然后停止。
配置

```
@SpringBootApplication
public class Application implements CommandLineRunner {

    public static Logger logger = LoggerFactory.getLogger(Application.class);

    public static void main(String[] args) {
        SpringApplication.run(Application.class, args).close();
    }

    @Autowired
    private KafkaTemplate<String, String> template;

    private final CountDownLatch latch = new CountDownLatch(3);

    @Override
    public void run(String... args) throws Exception {
        this.template.send("myTopic", "foo1");
        this.template.send("myTopic", "foo2");
        this.template.send("myTopic", "foo3");
        latch.await(60, TimeUnit.SECONDS);
        logger.info("All received");
    }

    @KafkaListener(topics = "myTopic")
    public void listen(ConsumerRecord<?, ?> cr) throws Exception {
        logger.info(cr.toString());
        latch.countDown();
    }

}
```
spring-boot管理了大部分配置，当使用本地的broker(Broker ：一台kafka服务器就是一个broker。一个集群由多个broker组成。一个broker可以容纳多个topic)时，我们只需要在spring-boot的配置中配置下面部分
application.properties. 

```
spring.kafka.consumer.group-id=foo
spring.kafka.consumer.auto-offset-reset=earliest
```


4参考
参考文档的这一部分详细介绍了包含Apache-kafka的Spring的各个组件。主要章节介绍了用Spring开发kafka应用程序的核心类。
4.1 为kafka使用spring
4.1.1 发送消息
kafka模板
kafka模板包装了一个生产者并提供了方便的方法用于发送数据到kafka主题中。异步和同步方法都有提供，异步方法返回future对象。

```
ListenableFuture<SendResult<K, V>> sendDefault(V data);

ListenableFuture<SendResult<K, V>> sendDefault(K key, V data);

ListenableFuture<SendResult<K, V>> sendDefault(int partition, K key, V data);

ListenableFuture<SendResult<K, V>> send(String topic, V data);

ListenableFuture<SendResult<K, V>> send(String topic, K key, V data);

ListenableFuture<SendResult<K, V>> send(String topic, int partition, V data);

ListenableFuture<SendResult<K, V>> send(String topic, int partition, K key, V data);

ListenableFuture<SendResult<K, V>> send(Message<?> message);

Map<MetricName, ? extends Metric> metrics();

List<PartitionInfo> partitionsFor(String topic);

<T> T execute(ProducerCallback<K, V, T> callback);

// Flush the producer.

void flush();

interface ProducerCallback<K, V, T> {

    T doInKafka(Producer<K, V> producer);

}
```
前3个方法需要提供默认主题给模板。
metrics和partitionsFor方法仅仅代表了底层Producer的相同方法。execute方法提供了对底层producer的直接访问。

使用模板，配置一个生产者工厂并且提供给模板的构造方法。

```
@Bean
public ProducerFactory<Integer, String> producerFactory() {
    return new DefaultKafkaProducerFactory<>(producerConfigs());
}

@Bean
public Map<String, Object> producerConfigs() {
    Map<String, Object> props = new HashMap<>();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    ...
    return props;
}

@Bean
public KafkaTemplate<Integer, String> kafkaTemplate() {
    return new KafkaTemplate<Integer, String>(producerFactory());
}
```
模板也能用标准的XML进行配置。
之后，使用模板时，只需要调用它的方法即可。

当时用带有Message<?>参数的方法，主题，分区和键信息提供在消息的头部分：
- KafkaHeaders.TOPIC
- KafkaHeaders.PARTITION_ID
- KafkaHeaders.MESSAGE_KEY
和消息负载一起成为数据。

随意的是，你可以通过生产者监听器配置模板以获取消息发送结果的异步回调(成功或失败)，来代替等待FUTURE完成。


```
public interface ProducerListener<K, V> {

    void onSuccess(String topic, Integer partition, K key, V value, RecordMetadata recordMetadata);

    void onError(String topic, Integer partition, K key, V value, Exception exception);

    boolean isInterestedInSuccess();

}
```


默认情况下，模板是用日志生产者监听器配置的，用于记录错误日志，并不会在发送成功后有所动作。
onSUccess方法只有当isInterestedInSuccess返回true时被调用。

方便起见，抽象的生产者监听器适配器被提供于你只想要只想实现其中的一个方法时，他为isInterestedInSuccess返回false。

请注意发送方法返回了一个ListenableFuture<SendResult>。你可以注册一个回调方法使用该监听器来接收异步发送的结果。

```
ListenableFuture<SendResult<Integer, String>> future = template.send("foo");
future.addCallback(new ListenableFutureCallback<SendResult<Integer, String>>() {

    @Override
    public void onSuccess(SendResult<Integer, String> result) {
        ...
    }

    @Override
    public void onFailure(Throwable ex) {
        ...
    }

});
```
SendResult有2个属性，ProducerRecord 和RecordMetadata，可参考kafka API文档了解。
（1.ProducerRecord 含义: 发送给Kafka Broker的key/value 值对

2.内部数据结构：
-- Topic （名字）
-- PartitionID ( 可选)
-- Key[( 可选 )
-- Value
3.生产者记录（简称PR）的发送逻辑:
<1> 若指定Partition ID,则PR被发送至指定Partition
<2> 若未指定Partition ID,但指定了Key, PR会按照hasy(key)发送至对应Partition
<3> 若既未指定Partition ID也没指定Key，PR会按照round-robin模式发送到每个Partition
<4> 若同时指定了Partition ID和Key, PR只会发送到指定的Partition (Key不起作用，代码逻辑决定)
4.生产者记录(PR)的实现：
 针对3,提供三种构造函数形参:

-- ProducerRecord(topic, partition, key, value)

-- ProducerRecord(topic, key, value)

-- ProducerRecord(topic, value)
)

如果你希望阻塞发送线程等待结果，你可以调用future的get()方法，你可能希望调用flush()方法在等待前或者，为了方便，模板有一个构造函数带有一个autoFlush参数，它将使模板进行flush()操作在每次发送后。请注意，那个flush()操作会显著的降低性能。

4.1.2 接收消息
配置了一个消息监听器容器并提供一个消息监听器或者使用@KafkaListener 注解即可接收消息。

消息监听器
当使用了消息监听器容器时你必须提供一个监听器来接收数据。现有四种消息监听器接口：


```
public interface MessageListener<K, V> {} 1

    void onMessage(ConsumerRecord<K, V> data);

}

public interface AcknowledgingMessageListener<K, V> {} 2

    void onMessage(ConsumerRecord<K, V> data, Acknowledgment acknowledgment);

}

public interface BatchMessageListener<K, V> {} 3

    void onMessage(List<ConsumerRecord<K, V>> data);

}

public interface BatchAcknowledgingMessageListener<K, V> {} 4

    void onMessage(List<ConsumerRecord<K, V>> data, Acknowledgment acknowledgment);

}
```
1. 当使用自动提交偏移时或者容器管理提交方法中的一种时使用第一个接口处理kafka消费者poll()操作接收到的数据。 
2. 当时用手动提交方法时使用第二个接口处理单一poll()来的消息
3. 类似1不过一次处理所有。如果监听器已经给出完整的批量数据后将不再支持AckMode.RECORD。


消息监听器容器

提供2个消息监听器容器的实现
- KafkaMessageListenerContainer
- ConcurrentMessageListenerContainer
KafkaMessageListenerContainer使用一个线程接收来自所有主题和分区的所有消息。而ConcurrentMessageListenerContainer代表一个或更多个KafkaMessageListenerContainer被用于多线程消费。

KafkaMessageListenerContainer
可使用下面的构造函数

```
public KafkaMessageListenerContainer(ConsumerFactory<K, V> consumerFactory,
                    ContainerProperties containerProperties)

public KafkaMessageListenerContainer(ConsumerFactory<K, V> consumerFactory,
                    ContainerProperties containerProperties,
                    TopicPartitionInitialOffset... topicPartitions)
```

他们每个都使用了消费者工厂和包含主题，分区以及其他配置的ContainerProperties对象。第二个构造函数被用于并发消息监听器容器用于分发主题分区初始化偏移给消费者实例，ContainerProperties有下面几个构造函数：

```
public ContainerProperties(TopicPartitionInitialOffset... topicPartitions)

public ContainerProperties(String... topics)

public ContainerProperties(Pattern topicPattern)
```
第一个构造函数接收一个TopicPartitionInitialOffset数组参数用于明确指示容器哪些分区被使用（使用消费者的assign()方法），并且带有一个可选的初始化位移：正值是一个默认的绝对偏移量，负值是在一个分区默认的相对当前最后的偏移量.TopicPartitionInitialOffset 有一个构造函数用于提供接收一个额外的布尔参数。如果传的是真，初始偏移量（正或负）与消费者当前位置有关。偏移量被用于容器启动时。第二个构造函数接收主题数组并且kafka根据group.id属性分配分区-分区围绕当前组。第三个构造函数使用正则表达式模式匹配消息。

可参考JAVA文档中ContainerProperties部分获取更多关于各种属性的配置。

并发消息监听器容器
只有一个类似于上面第一个的构造函数：

```
public ConcurrentMessageListenerContainer(ConsumerFactory<K, V> consumerFactory,
                            ContainerProperties containerProperties)
```

它也有一个属性 concurrency，像container.setConcurrency(3) 这样的操作将会创建3个 KafkaMessageListenerContainer

对第一个构造函数，kafka会针对消费者分区。对第二个构造，ConcurrentMessageListenerContainer 会根据代表的KafkaMessageListenerContainer 建立主题分区。

如果说6个主体分区被提供而并发数是3，每个容器会得到2个分区。如果是4个主题分区2个容器会得到2个分歧第三个容器会得到1个。如果并发数比主题分区数大，并发数会被自动减少使每个容器获得一个分区。

如果设置了client.id属性，根据并发该属性将会被附加于消费者实例。当JMS生效时需要提供独一无二的名字给Mbeans。
JMS:JMX（Java Management Extensions，即Java管理扩展）是一个为应用程序、设备、系统等植入管理功能的框架
MBean:在JMX规范中，管理构件定义如下：它是一个能代表管理资源的Java对象，遵从一定的设计模式，还需实现该规范定义的特定的接口。该定义了保证了所有的管理构件以一种标准的方式来表示被管理资源。

提交偏移量
提供了多个选项为提交偏移量。如果enable.auto.commit属性是真，kafka将会根据配置自动提交偏移量。如果为假，容器支持AckMode。

消费者poll()时会返回一个或多个ConsumerRecords；消息监听器被每条消息调用；下面介绍的各AckMode容器所采取的行动：
- RECORD-当监听器处理完记录返回时提交偏移量
- BATCH-当所有的poll()的消息被处理后提交偏移量
- TIME-只要距离上次提交已经过了ackTime时间就把处理过的所有记录提交
- COUNT-只要在上次提交后接收了ackCount个消息就把所有处理过的记录提交
- COUNT_TIME-类似TIME和COUNT的结合，任一条件满足即提交
- MANUAL-消息监听器等acknowledge()确认之后，执行BATCH的操作
- MANUAL_IMMEDIATE -只要Acknowledgment.acknowledge() 被监听器调用就立刻提交。
手动和立即手动提交需要监听器为AcknowledgingMessageListener或BatchAcknowledgingMessageListener

消费者使用commitSync() 或 commitAsync()方法，根据syncCommits 容器配置
Acknowledgment有下面方法：

```
public interface Acknowledgment {

    void acknowledge();

}
```
这使监听器控制何时提交偏移量。

@KafkaListener 注解
该注解为实现简单POJO监听器提供了机制：

```
public class Listener {

    @KafkaListener(id = "foo", topics = "myTopic")
    public void listen(String data) {
        ...
    }

}
```
该机制需要一个@EnableKafka注解在你的其中一个@Configuration注解了的配置类上以及一个监听器容器工厂，用于配置底层ConcurrentMessageListenerContainer：默认情况下，希望类名为kafkaListenerContainerFactory。

```
@Configuration
@EnableKafka
public class KafkaConfig {

    @Bean
    KafkaListenerContainerFactory<ConcurrentMessageListenerContainer<Integer, String>>
                        kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<Integer, String> factory =
                                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.setConcurrency(3);
        factory.getContainerProperties().setPollTimeout(3000);
        return factory;
    }

    @Bean
    public ConsumerFactory<Integer, String> consumerFactory() {
        return new DefaultKafkaConsumerFactory<>(consumerConfigs());
    }

    @Bean
    public Map<String, Object> consumerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, embeddedKafka.getBrokersAsString());
        ...
        return props;
    }
}
```
注意为了设置容器的属性，你必须对工厂使用getContainerProperties()方法。它用作注入容器的实际属性的模板。
你也可以使用明确的主题和分区（以及可选的，他们的初始偏移量）来配置POJO监听器。

```
@KafkaListener(id = "bar", topicPartitions =
        { @TopicPartition(topic = "topic1", partitions = { "0", "1" }),
          @TopicPartition(topic = "topic2", partitions = "0",
             partitionOffsets = @PartitionOffset(partition = "1", initialOffset = "100"))
        })
public void listen(ConsumerRecord<?, ?> record) {
    ...
}
```
每个分区都可以被明确定义在partitions 或 partitionOffsets属性中，但是不能同时设置。

当使用手动AckMode，监听器也能被提供于确认；这个例子说明了怎样用一个不同的容器工厂。

```
@KafkaListener(id = "baz", topics = "myTopic",
          containerFactory = "kafkaManualAckListenerContainerFactory")
public void listen(String data, Acknowledgment ack) {
    ...
    ack.acknowledge();
}
```
最后，消息的元数据也可从消息头获得：

```
@KafkaListener(id = "qux", topicPattern = "myTopic1")
public void listen(@Payload String foo,
        @Header(KafkaHeaders.RECEIVED_MESSAGE_KEY) Integer key,
        @Header(KafkaHeaders.RECEIVED_PARTITION_ID) int partition,
        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
    ...
}
```

从1.1版本开始，@KafkaListener注解的方法能被配置于接收全部从poll()中获取的批量消息.配置监听器容器工厂来创建批量监听器，请设置batchListener 属性：

```
@Bean
public KafkaListenerContainerFactory<?> batchFactory() {
    ConcurrentKafkaListenerContainerFactory<Integer, String> factory =
            new ConcurrentKafkaListenerContainerFactory<>();
    factory.setConsumerFactory(consumerFactory());
    factory.setBatchListener(true);  // <<<<<<<<<<<<<<<<<<<<<<<<<
    return factory;
}
```

接受一个简单的负载集合：

```
@KafkaListener(id = "list", topics = "myTopic", containerFactory = "batchFactory")
public void listen(List<String> list) {
    ...
}
```
主题，分区，偏移量等等都可以从并行有效负载的头部获取：

```
@KafkaListener(id = "list", topics = "myTopic", containerFactory = "batchFactory")
public void listen(List<String> list,
        @Header(KafkaHeaders.RECEIVED_MESSAGE_KEY) List<Integer> keys,
        @Header(KafkaHeaders.RECEIVED_PARTITION_ID) List<Integer> partitions,
        @Header(KafkaHeaders.RECEIVED_TOPIC) List<String> topics,
        @Header(KafkaHeaders.OFFSET) List<Long> offsets) {
    ...
}
```
或者你可以接受一个消息<?>列表，每个偏移量等等在每个消息中，但是他必须是该方法定义的唯一参数（除了使用手动提交时的可选确认）：

```
@KafkaListener(id = "listMsg", topics = "myTopic", containerFactory = "batchFactory")
public void listen14(List<Message<?>> list) {
    ...
}

@KafkaListener(id = "listMsgAck", topics = "myTopic", containerFactory = "batchFactory")
public void listen15(List<Message<?>> list, Acknowledgment ack) {
    ...
}
```
你也可以接收一个ConsumerRecord<?, ?>集合对象，但是他必须是方法定义的唯一参数（除了当使用手动提交时的可选确认）：

```
@KafkaListener(id = "listCRs", topics = "myTopic", containerFactory = "batchFactory")
public void listen(List<ConsumerRecord<Integer, String>> list) {
    ...
}

@KafkaListener(id = "listCRsAck", topics = "myTopic", containerFactory = "batchFactory")
public void listen(List<ConsumerRecord<Integer, String>> list, Acknowledgment ack) {
    ...
}
```

容器线程命名

当kafka消费者属性enable.auto.commit是false时，监听器容器现在使用2个执行器，一个用于调用消费者，另一个被用于调用监听器。你可以通过ContainerProperties的ContainerProperties属性设置consumerExecutor 和 listenerExecutor属性提供定制化的执行器。当使用池中的执行器时，请确保有足够的线程用于处理它们所使用的所有容器中的并发性。当使用ConcurrentMessageListenerContainer，每个消费者使用一个线程（并发）。

如果你没有提供执行器，SimpleAsyncTaskExecutor 将会被使用；这些执行器创建以<beanName>-C-n命名的消费者线程和<beanName>-L-n命名的监听器线程。对ConcurrentMessageListenerContainer来说，线程名字的<beanName>部分变为<beanName>-m，m代表消费者实例，n随容器启动每次自增。所以，当一个容器名为container，在容器第一次启动后容器内的线程将被命名为container-0-C-1 和 container-0-L-1, container-1-C-1等等。


过滤消息

在一些场景下，像重新平衡后，一个已经被处理过的消息可能会被重复发送。框架不会知道是否一个消息已经被处理了，这是一个应用级别的功能。这称为幂等接收器模式，Spring集成提供了它的实现。

S-K项目也通过FilteringMessageListenerAdapter 的方式提供了一些辅助，用于包装你的消费者监听器。该类实现了RecordFilterStrategy当你实现了该类中的filter方法去标明一个消息是重复并且应该被丢弃的。

也提供了一个FilteringAcknowledgingMessageListenerAdapter 用以包装一个AcknowledgingMessageListener。这将会有额外的ackDiscarded属性用于标明是否一个适配器应该丢弃消息：默认配置为true.

当使用@KafkaListener注解时，设置容器工厂的RecordFilterStrategy(和可选的ackDiscarded)，这个监听器将会被恰当的过滤适配器包装。

最后，FilteringBatchMessageListenerAdapter和FilteringBatchAcknowledgingMessageListenerAdapter被用于批量消息监听器。

重试发送

如果你的监听器产生了异常，默认行为是调用ErrorHandler，当你配置了的话，否则就只是记录下来。
有2个异常处理接口ErrorHandler and BatchErrorHandler；必须配置好符合消息监听器的类型。

为了重新发送，有2个方便的适配器RetryingMessageListenerAdapter和RetryingAcknowledgingMessageListenerAdapter，根据你是使用MessageListener还是AcknowledgingMessageListener去选用。

这些可以通过设置RetryTemplate和RecoveryCallback<Void>，可以参考spring-retry项目获取更多关于这些组件的信息。如果没有提供恢复回调，容器会在重试耗尽后收到异常。这种情况下如果配置了会调用ErrorHandler，否则只会记录日志。

当使用@KafkaListener注解时，给容器工厂设置RetryTemplate（以及可选的recoveryCallback），这样监听器会被适当的重试适配器包装起来。

RetryContext的内容会被传入RecoveryCallback根据监听器的类型。上下文总是有一个属性记录，它是发生故障的记录。如果你的监听器确保提供了额外的acknowledgment属性。方便起见，AbstractRetryingMessageListenerAdapter会提供静态常量给这些keys。可以参考他的javadoc.

没有任何重试适配器为批量消息监听器提供。

检测空闲异步用户

虽然效率高，但异步用户的一个问题是在空闲检测，如果某个时间段没有消息到达，用户可能希望采取一些行动。

你可以配置监听器容器来发布一个ListenerContainerIdleEvent事件当有时没有消息送达。当容器空闲时，事件会被推送每个idleEventInterval毫秒数。

为了配置这个特性，需要在容器中设置idleEventInterval:

```
@Bean
public KafKaMessageListenerContainer(ConnectionFactory connectionFactory) {
    ContainerProperties containerProps = new ContainerProperties("topic1", "topic2");
    ...
    containerProps.setIdleEventInterval(60000L);
    ...
    KafKaMessageListenerContainer<String, String> container = new KafKaMessageListenerContainer<>(...);
    return container;
}
```
或者为@KafkaListener注解配置：

```
@Bean
public ConcurrentKafkaListenerContainerFactory kafkaListenerContainerFactory() {
    ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
    ...
    factory.getContainerProperties().setIdleEventInterval(60000L);
    ...
    return factory;
}
```
每种情况下，当容器空闲时会每分钟推送一次。

时间消费者

你可以用ApplicationListener的实现捕获这些事件-一个通用的监听器或者是一个专门接受特定事件的监听器。你也能使用SPRING4.2推出的@EventListener注解。

下面的例子在一个类中包含了@KafkaListener和@EventListener。重要的是要理解应用程序侦听器将为所有容器获取事件，因此，如果您希望根据哪个容器空闲，采取特定的操作，您可能需要检查侦听器id。为此状态你可以使用@EventListener。

该事件有4个属性：
- source-监听器容器实例
- id-监听器id（或容器名）
- idleTime-事件推送时的容器空闲时间
- topicPartitions-事件创建时容器被分配的主题或分区


```
public class Listener {

    @KafkaListener(id = "qux", topics = "annotated")
    public void listen4(@Payload String foo, Acknowledgment ack) {
        ...
    }

    @EventListener(condition = "event.listenerId.startsWith('qux-')")
    public void eventHandler(ListenerContainerIdleEvent event) {
        this.event = event;
        eventLatch.countDown();
    }

}
```
重点：
事件监听器或看到所有容器的事件；所以上面的例子中，我们限定事件只接收该ID的。由于容器支持创建并发的@KafkaListener注解监听器，实际容器命名为 id-n ，这里的n代表支持并发的每个实例的唯一值。因此我们使用的限定条件为startsWith.

注意：
如果你想使用空闲事件来关闭监听器容器，你不应该对调用监听器的线程使用container.stop()。这将导致延迟和不必要的日志消息。相反你可以把事件递交给其他线程来停止容器。同样的，不应该在时间里stop()容器如果他是一个子容器，你应该停止并发容器.
        
        
空闲时的当前位置
    
    当你的监听器实现了ConsumerSeekAware并检测到空闲时请注意你能获取到当前位置。请看`the section called “Seeking to a Specific Offset”.的onIdleContainer()部分。

主题/分区初始化偏移量
有几种方式这是一个分区的初始化偏移量。
当手动分区时，仅需要配置TopicPartitionInitialOffset参数设置初始偏移量（如果需要的话）（(参见 the section called “Message Listener Containers”)）。你也能在任何时候寻求特定的偏移量。

在使用broker分配分区的组管理时：
-对一个新的group.id，初始化偏移量由auto.offset.reset consumer属性决定 (值为earliest或latest) 
-对已存在的group.id，初始化偏移量是那个group.id的当前偏移量，但是，您可以在初始化期间（或此后的任何时间）寻求特定的偏移量。

寻求特定的偏移量
为止，你的监听器必须实现ConsumerSeekAware，它具有以下方法：

```
void registerSeekCallback(ConsumerSeekCallback callback);

void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback);

void onIdleContainer(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback);
```
第一个方法当容器启动时被调用；回调会在初始化后的任意时间查找时被调用。你应该保存一个指向该回调的参数；如果你在多个容器中使用相同的监听器（或在ConcurrentMessageListenerContainer中）你应该保存回调在ThreadLocal或其他结构的键值对的监听线程。

当使用组管理时，第二个方法在分配变化时调用。你可以用这个方法，例如通过调用回调去设置分区的初始化偏移量;你必须使用回调参数，而不是传到registerSeekCallback中的那个。如果你自己明确的分区了这个方法永远不会被调用；那种情况下需使用TopicPartitionInitialOffset。

回调有一个方法：

```
void seek(String topic, int partition, long offset);
```
当一个空闲容器被检测到时你也可以执行onIdleContainer()来寻求操作；参见 the section called “Detecting Idle Asynchronous Consumers”中关于怎样使空闲容器被检测到的部分。

4.1.3 序列化/反序列化和消息转换
KAFKA提供了一个高阶API来序列化/反序列化记录的值和key.org.apache.kafka.common.serialization.Serializer<T>和org.apache.kafka.common.serialization.Deserializer<T>抽象和一些内置实现。与此同时我们也能给消费者或生产中配置属性来配置指定的简单序列化/反序列化类，例如：

```
props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, IntegerDeserializer.class);
props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
...
props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, IntegerSerializer.class);
props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
```
对于更复杂或特殊的情况，因此KafkaProducer和KafkaConsumer提供了重载的构造函数分别接收（反）序列化实例来处理键和/或值。

为了满足该API，DefaultKafkaProducerFactory和DefaultKafkaConsumerFactory也提供了属性来允许注入一个定制的（反）序列化到目标生产者/消费者中去。

为此，S-K也提供了基于JACKSON JSON对象映射的JsonSerializer/JsonDeserializer实现。JsonSerializer是非简单并且只允许将任何JAVA对象转为JSON byte[]数组，JsonDeserializer需要一个额外的Class<?> targetType参数来允许反序列化一个消费到的byte[]到正确的目标对象。

```
JsonDeserializer<Bar> barDeserializer = new JsonDeserializer<>(Bar.class);
```
JsonSerializer和JsonDeserializer都可以使用一个ObjectMapper来定制化。你也能在configure(Map<String, ?> configs, boolean isKey)方法中扩展他们来实现特殊的配置逻辑.

尽管序列化/反序列化API从低级别的KAFKA消费者生产者视角来说十分简单灵活，你仍可能需要在SPRING消息级别更灵活的，这时你可以选用@KafkaListener注解或者Spring Integration，来清爽的进行org.springframework.messaging.Message的转换，S-K提供了一个MessageConverter抽象和MessagingMessageConverter实现以及它的StringJsonMessageConverter 定制化。MessageConverter可直接被注入到KafkaTemplate实例今儿通过AbstractKafkaListenerContainerFactory类定义@KafkaListener.containerFactory()属性：

```
@Bean
public KafkaListenerContainerFactory<?> kafkaJsonListenerContainerFactory() {
    ConcurrentKafkaListenerContainerFactory<Integer, String> factory =
        new ConcurrentKafkaListenerContainerFactory<>();
    factory.setConsumerFactory(consumerFactory());
    factory.setMessageConverter(new StringJsonMessageConverter());
    return factory;
}
...
@KafkaListener(topics = "jsonData",
                containerFactory = "kafkaJsonListenerContainerFactory")
public void jsonListener(Foo foo) {
...
}
```

当使用@KafkaListener时，需要提供给消息装唤起参数类型来帮助进行转换。
注意，在 Spring Integration或the KafkaTemplate.send(Message<?> message)中使用StringJsonMessageConverter时，你应该使用StringDeserializer在消费者StringSerializer在生产者的配置中.

4.1.4日志压缩
当使用日志压缩时，可以发送和接收带有null有效载荷的消息，这些消息标识了KEYS的删除。
从1.0.3开始支持，现在已经完全支持。

仅仅通过传递null到KafkaTemplate 的send()的值参数中来发送null负载.一个异常是send(Message<?> message)变体。因为 spring-messaging Message<?>不能有空负载，一个特殊的负载类型KafkaNull被用于框架发送null.为了方便，提供了静态KafkaNull.INSTANCE.

当使用消息监听器容器时，接收到的ConsumerRecord将会有一个null的value().

为配置@KafkaListener来处理null负载，你必须使用带有required = false属性的@Payload注解；你将精彩需要key所以你的应用会知道哪些key被删除了。

```
@KafkaListener(id = "deletableListener", topics = "myTopic")
public void listen(@Payload(required = false) String value, @Header(KafkaHeaders.RECEIVED_MESSAGE_KEY) String key) {
    // value == null represents key deletion
}
```
当使用了一个类级别的@KafkaListener，你需要一些额外配置，一个@KafkaHandler方法并带有上面提到的KafkaNull负载。

```
@KafkaListener(id = "multi", topics = "myTopic")
static class MultiListenerBean {

    private final CountDownLatch latch1 = new CountDownLatch(2);

    @KafkaHandler
    public void listen(String foo) {
        ...
    }

    @KafkaHandler
    public void listen(Integer bar) {
        ...
    }

    @KafkaHandler
    public void delete(@Payload(required = false) KafkaNull nul, @Header(KafkaHeaders.RECEIVED_MESSAGE_KEY) int key) {
        ...
    }

}
```
4.2 KAFKA流的支持
4.2.1 介绍
从1.1.4开始，S-K提供了第一个对KAFKA流支持的类。在SPRING应用中使用时，需要kafka-streams jar包。他是s-k项目的可选依赖并且没有被及物的下载。

4.2.2 基础
KAFKA流文档建议使用下面这种方式使用API：

```
// Use the builders to define the actual processing topology, e.g. to specify
// from which input topics to read, which stream operations (filter, map, etc.)
// should be called, and so on.

KStreamBuilder builder = ...;  // when using the Kafka Streams DSL
//
// OR
//
TopologyBuilder builder = ...; // when using the Processor API

// Use the configuration to tell your application where the Kafka cluster is,
// which serializers/deserializers to use by default, to specify security settings,
// and so on.
StreamsConfig config = ...;

KafkaStreams streams = new KafkaStreams(builder, config);

// Start the Kafka Streams instance
streams.start();

// Stop the Kafka Streams instance
streams.close();
```
所以我们有2个主要组件KStreamBuilder （也继承了TopologyBuilder ）使用一个API来创建KStream（或KTable）实例，KafkaStreams 来管理他们的生命周期。请注意：所有的KStream 实例暴露给KafkaStreams实例通过一个单一的KStreamBuilder，将会同时启动和停止，即使他们已经有了完全不同的逻辑。换句话说所有我们通过KStreamBuilder 定义的流都被绑定到一个生命周期控制。一旦一个KafkaStreams 实例被通过streams.close()关闭，他将不能再重启，一个新的KafkaStreams 实例必须被创建重启流处理.

4.2.3 Spring管理
为了简化Spring应用程序上下文中KAFKA流的使用，并通过容器使用生命周期管理，s-k引入了KStreamBuilderFactoryBean.这是一个AbstractFactoryBean实现以暴露KStreamBuilder 单实例作为一个bean:

```
@Bean
public FactoryBean<KStreamBuilder> myKStreamBuilder(StreamsConfig streamsConfig) {
    return new KStreamBuilderFactoryBean(streamsConfig);
}
```
KStreamBuilderFactoryBean 也实现了SmartLifecycle 来管理一个内部KafkaStreams实例的生命周期。类似于KAFKA流API，KStream 必须在启动KafkaStreams前定义，而且也被应用于为了KAKFA流的SPRING api。因此当我们在KStreamBuilderFactoryBean使用了默认的autoStartup = true时，我们必须在应用上下文刷新前在KStreamBuilder 声明KStream .例如，KStream 可以仅仅是一个普通的bean定义,同事KAFKA流API用起来毫无影响：

```
@Bean
public KStream<?, ?> kStream(KStreamBuilder kStreamBuilder) {
    KStream<Integer, String> stream = kStreamBuilder.stream(STREAMING_TOPIC1);
    // Fluent KStream API
    return stream;
}
```
如果你想要手动控制生命周期（例如在一些条件下停止和启动），你可以参考KStreamBuilderFactoryBean 直接使用工厂bean(&)前缀。因为KStreamBuilderFactoryBean利用内部的KafkaStreams 实例，停止和再次重启是安全操作，一个新的KafkaStreams 被创建在每个start()。而且如果你想要单独控制每个KStream 实例你可以考虑使用不同的KStreamBuilderFactoryBean。

你可以定制KStreamBuilderFactoryBean 的KafkaStreams.StateListener和Thread.UncaughtExceptionHandler选项，他们代表着内部的KafkaStreams 实例，如果你想要直接执行一些KafkaStreams 操作这个内部的KafkaStreams 实例可以通过KStreamBuilderFactoryBean.getKafkaStreams()访问。

4.2.4 JSON串行解串器
读写JSON格式存储的主题或状态时进行序列化和反序列化，S-K提供了JSON串行解串器实现，使用JSON，委派到jsonserializer和JsonDeserializer在序列化/反序列化的部分描述。JSON串行解串器通过构造函数（目标类型和/或对象映射）提供了同样的配置项。在下面的例子里我们通过它序列化和反序列化KAFKA流中的Foo负载-无论是否需要一个实例它都能以同样的方式.

```
stream.through(Serdes.Integer(), new JsonSerde<>(Foo.class), "foos");
```
4.2.5 配置
KStreamBuilderFactoryBean需要一个特殊属性MAP或一个StreamsConfig 实例来配置KAFKA流环境。参考KAFKA文档寻求更多选项。

为了避免在大多数情况下的样板代码，尤其是当你开发微服务时，S-K提供了@EnableKafkaStreams注解，需要跟@Configuration注解一起使用。只有当你需要使用defaultKafkaStreamsConfig 名来声明StreamsConfig类时.一个名为defaultKStreamBuilder KStreamBuilder bean将被自动声明在应用上下文中。任何额外的KStreamBuilderFactoryBean也将被声明和使用。
4.2.6 KAFKA流示例

```
@Configuration
@EnableKafka
@EnableKafkaStreams
public static class KafkaStreamsConfiguration {

    @Bean(name = KafkaStreamsDefaultConfiguration.DEFAULT_STREAMS_CONFIG_BEAN_NAME)
    public StreamsConfig kStreamsConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "testStreams");
        props.put(StreamsConfig.KEY_SERDE_CLASS_CONFIG, Serdes.Integer().getClass().getName());
        props.put(StreamsConfig.VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass().getName());
        props.put(StreamsConfig.TIMESTAMP_EXTRACTOR_CLASS_CONFIG, WallclockTimestampExtractor.class.getName());
        return new StreamsConfig(props);
    }

    @Bean
    public KStream<Integer, String> kStream(KStreamBuilder kStreamBuilder) {
        KStream<Integer, String> stream = kStreamBuilder.stream("streamingTopic1");
        stream
                .mapValues(String::toUpperCase)
                .groupByKey()
                .reduce((String value1, String value2) -> value1 + value2,
                		TimeWindows.of(1000),
                		"windowStore")
                .toStream()
                .map((windowedId, value) -> new KeyValue<>(windowedId.key(), value))
                .filter((i, s) -> s.length() > 40)
                .to("streamingTopic2");

        stream.print();

        return stream;
    }

}
```

4.3 测试应用
4.3.1 介绍
spring-kafka-test jar含有一些有用的工具帮助你进行测试。
4.3.2 JUnit
o.s.kafka.test.utils.KafkaUtils提供了一些静态方法设置消费者和生产者的属性:

```
/**
 * Set up test properties for an {@code <Integer, String>} consumer.
 * @param group the group id.
 * @param autoCommit the auto commit.
 * @param embeddedKafka a {@link KafkaEmbedded} instance.
 * @return the properties.
 */
public static Map<String, Object> consumerProps(String group, String autoCommit,
                                       KafkaEmbedded embeddedKafka) { ... }

/**
 * Set up test properties for an {@code <Integer, String>} producer.
 * @param embeddedKafka a {@link KafkaEmbedded} instance.
 * @return the properties.
 */
public static Map<String, Object> senderProps(KafkaEmbedded embeddedKafka) { ... }
```
JUnit @Rule注解提供了嵌入的kafka服务

```
/**
 * Create embedded Kafka brokers.
 * @param count the number of brokers.
 * @param controlledShutdown passed into TestUtils.createBrokerConfig.
 * @param topics the topics to create (2 partitions per).
 */
public KafkaEmbedded(int count, boolean controlledShutdown, String... topics) { ... }

/**
 *
 * Create embedded Kafka brokers.
 * @param count the number of brokers.
 * @param controlledShutdown passed into TestUtils.createBrokerConfig.
 * @param partitions partitions per topic.
 * @param topics the topics to create.
 */
public KafkaEmbedded(int count, boolean controlledShutdown, int partitions, String... topics) { ... }
```

内嵌的kafka有一个实用工具方法允许你消费所有他创建的主题：

```
Map<String, Object> consumerProps = KafkaTestUtils.consumerProps("testT", "false", embeddedKafka);
DefaultKafkaConsumerFactory<Integer, String> cf = new DefaultKafkaConsumerFactory<Integer, String>(
        consumerProps);
Consumer<Integer, String> consumer = cf.createConsumer();
embeddedKafka.consumeFromAllEmbeddedTopics(consumer);
```
KafkaTestUtils 有一些工具方法来从消费者取出结果：

```
/**
 * Poll the consumer, expecting a single record for the specified topic.
 * @param consumer the consumer.
 * @param topic the topic.
 * @return the record.
 * @throws org.junit.ComparisonFailure if exactly one record is not received.
 */
public static <K, V> ConsumerRecord<K, V> getSingleRecord(Consumer<K, V> consumer, String topic) { ... }

/**
 * Poll the consumer for records.
 * @param consumer the consumer.
 * @return the records.
 */
public static <K, V> ConsumerRecords<K, V> getRecords(Consumer<K, V> consumer) { ... }
```

Usage：

```
...
template.sendDefault(0, 2, "bar");
ConsumerRecord<Integer, String> received = KafkaTestUtils.getSingleRecord(consumer, "topic");
...
```
当内嵌kafka服务被JUnit启动后，他设置了一个系统参数spring.embedded.kafka.brokers作为地址。KafkaEmbedded.SPRING_EMBEDDED_KAFKA_BROKERS作为一个方便的常量被提供。


4.3.3 Hamcrest Matchers(junit的匹配器)
o.s.kafka.test.hamcrest.KafkaMatchers

```
/**
 * @param key the key
 * @param <K> the type.
 * @return a Matcher that matches the key in a consumer record.
 */
public static <K> Matcher<ConsumerRecord<K, ?>> hasKey(K key) { ... }

/**
 * @param value the value.
 * @param <V> the type.
 * @return a Matcher that matches the value in a consumer record.
 */
public static <V> Matcher<ConsumerRecord<?, V>> hasValue(V value) { ... }

/**
 * @param partition the partition.
 * @return a Matcher that matches the partition in a consumer record.
 */
public static Matcher<ConsumerRecord<?, ?>> hasPartition(int partition) { ... }
```

4.3.4 AssertJ Conditions 断言条件

```
/**
 * @param key the key
 * @param <K> the type.
 * @return a Condition that matches the key in a consumer record.
 */
public static <K> Condition<ConsumerRecord<K, ?>> key(K key) { ... }

/**
 * @param value the value.
 * @param <V> the type.
 * @return a Condition that matches the value in a consumer record.
 */
public static <V> Condition<ConsumerRecord<?, V>> value(V value) { ... }

/**
 * @param partition the partition.
 * @return a Condition that matches the partition in a consumer record.
 */
public static Condition<ConsumerRecord<?, ?>> partition(int partition) { ... }
```
4.3.5 例子

```
public class KafkaTemplateTests {

    private static final String TEMPLATE_TOPIC = "templateTopic";

    @ClassRule
    public static KafkaEmbedded embeddedKafka = new KafkaEmbedded(1, true, TEMPLATE_TOPIC);

    @Test
    public void testTemplate() throws Exception {
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps("testT", "false", embeddedKafka);
        DefaultKafkaConsumerFactory<Integer, String> cf =
                            new DefaultKafkaConsumerFactory<Integer, String>(consumerProps);
        ContainerProperties containerProperties = new ContainerProperties(TEMPLATE_TOPIC);
        KafkaMessageListenerContainer<Integer, String> container =
                            new KafkaMessageListenerContainer<>(cf, containerProperties);
        final BlockingQueue<ConsumerRecord<Integer, String>> records = new LinkedBlockingQueue<>();
        container.setupMessageListener(new MessageListener<Integer, String>() {

        	@Override
        	public void onMessage(ConsumerRecord<Integer, String> record) {
                System.out.println(record);
                records.add(record);
            }

        });
        container.setBeanName("templateTests");
        container.start();
        ContainerTestUtils.waitForAssignment(container, embeddedKafka.getPartitionsPerTopic());
        Map<String, Object> senderProps = KafkaTestUtils.senderProps(embeddedKafka.getBrokersAsString());
        ProducerFactory<Integer, String> pf =
                             new DefaultKafkaProducerFactory<Integer, String>(senderProps);
        KafkaTemplate<Integer, String> template = new KafkaTemplate<>(pf);
        template.setDefaultTopic(TEMPLATE_TOPIC);
        template.sendDefault("foo");
        assertThat(records.poll(10, TimeUnit.SECONDS), hasValue("foo"));
        template.sendDefault(0, 2, "bar");
        ConsumerRecord<Integer, String> received = records.poll(10, TimeUnit.SECONDS);
        assertThat(received, hasKey(2));
        assertThat(received, hasPartition(0));
        assertThat(received, hasValue("bar"));
        template.send(TEMPLATE_TOPIC, 0, 2, "baz");
        received = records.poll(10, TimeUnit.SECONDS);
        assertThat(received, hasKey(2));
        assertThat(received, hasPartition(0));
        assertThat(received, hasValue("baz"));
    }

}
```
上面使用了hamcrest matchers，使用AssertJ后的部分见下面：

```
...
        assertThat(records.poll(10, TimeUnit.SECONDS)).has(value("foo"));
        template.sendDefault(0, 2, "bar");
        ConsumerRecord<Integer, String> received = records.poll(10, TimeUnit.SECONDS);
        assertThat(received).has(key(2));
        assertThat(received).has(partition(0));
        assertThat(received).has(value("bar"));
        template.send(TEMPLATE_TOPIC, 0, 2, "baz");
        received = records.poll(10, TimeUnit.SECONDS);
        assertThat(received).has(key(2));
        assertThat(received).has(partition(0));
        assertThat(received).has(value("baz"));
    }
}
```


5 Spring Integration （SpringIntegration是Spring框架创建的又一个API，面向企业应用集成（EAI））
  
  
6 其他资源
    除了该帮助文档之外，这里有一些其他资源帮助你学习KAFKA和SPRING

```
<ul class="itemizedlist" style="list-style-type: disc; "><li class="listitem">
<a class="ulink" href="https://kafka.apache.org/" target="_top">Apache Kafka Project Home Page</a>
</li><li class="listitem">
<a class="ulink" href="http://projects.spring.io/spring-kafka/" target="_top">Spring for Apache Kafka Home Page</a>
</li><li class="listitem">
<a class="ulink" href="https://github.com/spring-projects/spring-kafka" target="_top">Spring for Apache Kafka GitHub Repository</a>
</li><li class="listitem">
<a class="ulink" href="https://github.com/spring-projects/spring-integration-kafka" target="_top">Spring Integration Kafka Extension GitHub Repository</a>
</li></ul>
```

    

