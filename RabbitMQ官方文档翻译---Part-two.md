# Work Queues

(using the Java Client)

![](http://www.rabbitmq.com/img/tutorials/python-two.png)

在第一篇教程中，我们编写了用于从命名队列发送和接收消息的程序。 在这一个中，我们将创建一个工作队列，用于在多个工作人员之间分配耗时的任务。

工作队列（又名：任务队列）背后的主要思想是避免立即执行资源密集型任务，并且必须等待完成。 相反，我们安排稍后完成任务。 我们将任务封装为消息并将其发送到队列。 在后台运行的工作进程将弹出任务并最终执行作业。 当你运行许多Worker时，任务将在他们之间共享。

这个概念在Web应用程序中特别有用，因为在短的HTTP请求窗口中无法处理复杂的任务。

# Preparation（准备）

在本教程的前一部分中，我们发送了一条包含“Hello World！”的消息。 现在我们将发送代表复杂任务的字符串。 我们没有真实世界的任务，比如要调整大小的图像或要渲染的PDF文件，所以让我们假装我们很忙 - 使用Thread.sleep（）函数来伪装它。 我们将把字符串中的点数作为它的复杂度; 每一个点都会占用一秒的“工作”。 例如，Hello ...描述的假任务将需要三秒钟。

我们稍微修改前面例子中的Send.java代码，以允许从命令行发送任意消息。 这个程序将把任务安排到我们的工作队列中，所以让我们把它命名为NewTask.java：

String message = getMessage(argv);

channel.basicPublish("", "hello", null, message.getBytes());

System.out.println(" [x] Sent '" + message + "'");

从命令行参数获取消息：

private static String getMessage(String[] strings){
    if (strings.length < 1)
        return "Hello World!";
    return joinStrings(strings, " ");
}

private static String joinStrings(String[] strings, String delimiter) {
    int length = strings.length;
    if (length == 0) return "";
    StringBuilder words = new StringBuilder(strings[0]);
    for (int i = 1; i < length; i++) {
        words.append(delimiter).append(strings[i]);
    }
    return words.toString();
}

我们的旧Recv.java程序也需要进行一些更改：它需要伪造邮件正文中每个点的第二个工作。 它将处理交付的消息并执行任务，所以我们称之为Worker.java：

final Consumer consumer = new DefaultConsumer(channel) {
  @Override
  public void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties properties, byte[] body) throws IOException {
    String message = new String(body, "UTF-8");

    System.out.println(" [x] Received '" + message + "'");
    try {
      doWork(message);
    } finally {
      System.out.println(" [x] Done");
    }
  }
};
boolean autoAck = true; // acknowledgment is covered below
channel.basicConsume(TASK_QUEUE_NAME, autoAck, consumer);

我们的假任务模拟执行时间：

private static void doWork(String task) throws InterruptedException {
    for (char ch: task.toCharArray()) {
        if (ch == '.') Thread.sleep(1000);
    }
}

# Round-robin dispatching（循环调度）

使用任务队列的优点之一是能够轻松地平行工作。 如果我们正在积累积压的工作，我们可以增加更多的Worker，并且这种方式很容易扩展。

首先，让我们试着同时运行两个工人实例。 他们都会从队列中获取消息，但具体到底是什么？ 让我们来看看。

您需要打开三个控制台。 两个将运行工人程序。 这些控制台将成为我们的两个消费者 - C1和C2。

在第三个我们将发布新的任务。 一旦你运行了消费者们，你可以发布几条消息：

 shell 3

java -cp $CP NewTask

 => First message.

java -cp $CP NewTask

 => Second message..

java -cp $CP NewTask

 => Third message...

java -cp $CP NewTask

 => Fourth message....

java -cp $CP NewTask

 => Fifth message.....

让我们看看交付给我们Worker的东西：

java -cp $CP Worker

 => [*] Waiting for messages. To exit press CTRL+C

 => [x] Received 'First message.'

 => [x] Received 'Third message...'

 => [x] Received 'Fifth message.....'

java -cp $CP Worker

 => [*] Waiting for messages. To exit press CTRL+C

 => [x] Received 'Second message..'

 => [x] Received 'Fourth message....'

默认情况下，RabbitMQ将按顺序将每条消息发送给下一个使用者。 平均而言，每个消费者将获得相同数量的消息。 这种分配消息的方式称为循环法。 尝试与三名或更多的工人。

# Message acknowledgment（消息确认）

做任务可能需要几秒钟的时间。 你可能想知道如果其中一个消费者开始一项长期任务并且只是部分完成而死亡会发生什么。 使用我们当前的代码，一旦RabbitMQ向客户发送消息，它立即将其标记为删除。 在这种情况下，如果你杀了一个Worker，我们将失去刚刚处理的信息。 我们也会失去所有派发给这个特定Worker但尚未处理的消息。

但我们不想失去任何任务。 如果一名Worker死亡，我们希望将任务交付给另一名Worker。

为了确保消息永不丢失，RabbitMQ支持消息确认（GY 需要进一步学习）。 消费者发回ack（nowledgement），告诉RabbitMQ收到，处理了特定的消息，并且RabbitMQ可以自由删除它。

如果消费者死亡（其通道关闭，连接关闭或TCP连接丢失），RabbitMQ将理解消息未被完全处理，并将重新排队。 如果有其他消费者同时在线，它会迅速将其重新发送给另一位消费者。 这样，即使Worker偶尔死亡，也可以确保没有任何信息丢失。

没有任何消息超时; 当消费者死亡时，RabbitMQ将重新传递消息。 即使处理消息需要非常很长的时间也没关系。

手动消息确认默认打开（GY 需要进一步学习）。 在前面的例子中，我们通过autoAck = true标志明确地关闭了它们。 一旦我们完成了一项任务，现在是时候将这个标志设置为false并且向工作人员发送正确的确认。

channel.basicQos(1); // accept only one unack-ed message at a time (see below)

final Consumer consumer = new DefaultConsumer(channel) {
  @Override
  public void handleDelivery(String consumerTag, Envelope envelope, AMQP.BasicProperties properties, byte[] body) throws IOException {
    String message = new String(body, "UTF-8");

    System.out.println(" [x] Received '" + message + "'");
    try {
      doWork(message);
    } finally {
      System.out.println(" [x] Done");
      channel.basicAck(envelope.getDeliveryTag(), false);
    }
  }
};
boolean autoAck = false;
channel.basicConsume(TASK_QUEUE_NAME, autoAck, consumer);

使用这段代码，我们可以确定，即使在处理消息时使用CTRL + C来杀死一个工作者，也不会丢失任何东西。 工人死后不久，所有未确认的消息将被重新发送。

**_如果CTRL+C杀死一个工作者，那么它处理过的所有任务都会被重新分发，哪怕是已经成功处理过的任务。 add by gy_**

确认必须在收到的传递的相同频道上发送。 试图确认使用不同的通道会导致通道级协议异常。 有关确认信息，请参阅文档指南以了解更多信息。

# 忘记确认
错过basicAck是一个常见的错误。 这是一个很容易的错误，但后果是严重的。 当你的客户退出时（这可能看起来像随机的重新传送），消息将被重新传递，但是RabbitMQ会吃掉越来越多的内存，因为它不能释放任何unacked的消息。

# Message durability(消息持久性）
我们已经学会了如何确保即使消费者死亡，任务也不会丢失。 但是如果RabbitMQ服务器停止，我们的任务仍然会丢失。

当RabbitMQ退出或崩溃时，它会忘记队列和消息，除非您告诉它不要。 需要做两件事来确保消息不会丢失：我们需要将队列和消息标记为持久。

首先，我们需要确保RabbitMQ永远不会失去我们的队列。 为了做到这一点，我们需要宣布它是持久的：

boolean durable = true;
channel.queueDeclare("hello", durable, false, false, null);

虽然这个命令本身是正确的，但它在我们目前的设置中不起作用。 那是因为我们已经定义了一个名为hello的队列，这个队列并不耐用。 RabbitMQ不允许您使用不同的参数重新定义现有的队列，并会向任何试图执行该操作的程序返回错误。 但是有一个快速的解决方法 - 让我们声明一个具有不同名称的队列，例如task_queue：

boolean durable = true;
channel.queueDeclare("task_queue", durable, false, false, null);

该queueDeclare更改需要应用于生产者和消费者代码。

此时我们确信，即使RabbitMQ重新启动，task_queue队列也不会丢失。 现在我们需要将消息标记为持久 - 将MessageProperties（实现BasicProperties）设置为值PERSISTENT_TEXT_PLAIN。

import com.rabbitmq.client.MessageProperties;

channel.basicPublish("", "task_queue",
            MessageProperties.PERSISTENT_TEXT_PLAIN,
            message.getBytes());

关于消息持久性的说明
将邮件标记为永久邮件并不能完全保证邮件不会丢失。 尽管它告诉RabbitMQ将消息保存到磁盘，但RabbitMQ接收到消息并且尚未保存消息时仍有一段时间窗口。 此外，RabbitMQ不会为每条消息执行fsync（2） - 它可能只是保存到缓存中，并没有真正写入磁盘。 持久性保证不强，但对我们简单的任务队列来说已经足够了。 如果您需要更强大的保证，那么您可以使用Publisher确认。

# Fair dispatch(公平分发)