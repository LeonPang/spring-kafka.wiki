经验	
1	ID唯一
2	代码配置大于配置文件
3	手动配置时必须指明反序列化，同理可得手动配置生产者时要指明序列化类
4	组名称必须有
5	listener注解注释的方法的参数是有着严格区分的，不然会报错，但是跟发送的消息无关，而是跟
	你提交方式有关，比如只有手动的2种ACK模式才会有Acknowledgment对象参数
	测试发现MANUAL和MANUAL_IMMEDIATE都可以生成ack参数
6	带有  @Header(KafkaHeaders. 没试出来
7	在一个bean中配置多个listener，不设ID用同一个group-id可以正常接收
8	接收到的消息哪怕用LIST接也只有一个
	因为在S-K的管理之下，所有到达listener的消息都是从阻塞队列取出来的
	而实际上已经poll到了，如果你设了自动提交就会发现没处理的也已经被offset提交过了。
