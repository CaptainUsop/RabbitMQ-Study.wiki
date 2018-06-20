# 本教程假定RabbitMQ在标准端口（5672）上的本地主机上安装并运行。 如果您使用不同的主机，端口或凭证，则连接设置需要进行调整。
# 如果您在阅读本教程时遇到困难，可以通过邮件列表与我们联系。

**介绍**
RabbitMQ是一个消息代理：它接受和转发消息。 你可以把它想象成一个邮局：当你把你想要发布的邮件放在邮箱里时，你可以确定先生或女士邮递员最终将邮件发送给你的收件人。 在这个比喻中，RabbitMQ是邮政信箱，邮局和邮递员。
RabbitMQ和邮局的主要区别在于它不处理纸张，而是接受，存储和转发二进制数据块 - 消息。
RabbitMQ和一般的消息传递使用一些术语。
Producing意味着发送。 一个发送消息的程序是一个生产者：

![](http://www.rabbitmq.com/img/tutorials/producer.png)

队列是生活在RabbitMQ中的邮箱的名称。 尽管消息流经RabbitMQ和您的应用程序，但它们只能存储在队列中。 一个队列只受主机内存和磁盘限制的约束，它本质上是一个很大的消息缓冲区。 多个生产者可以发送消息进入一个队列，并且多个消费者可以尝试从一个队列接收数据。 这就是我们代表队列的方式：

![](http://www.rabbitmq.com/img/tutorials/queue.png)

消费与接受有类似的意义。 消费者大多是一个等待接收消息的程序：

![](http://www.rabbitmq.com/img/tutorials/consumer.png)

请注意：生产者，消费者和经纪人不必在同一主机上; 实际上在大多数应用程序中它们并不是在同一台主机上的。

"Hello World"
（使用Java客户端）
在本教程的这一部分中，我们将用Java编写两个程序; 一个发送单个消息的生产者，以及接收消息并将其打印出来的消费者。 我们将详细介绍Java API中的一些细节，专注于这个非常简单的事情，以便开始使用。 这是一个消息传递的“Hello World”。
在下图中，“P”是我们的生产者，“C”是我们的消费者。 中间的盒子是一个队列 - RabbitMQ代表消费者保存的消息缓冲区。

![](http://www.rabbitmq.com/img/tutorials/python-one.png)


***

Java客户端库
RabbitMQ提供多种协议。 本教程使用AMQP 0-9-1，它是一种开放的通用消息传递协议。 有许多不同语言的RabbitMQ客户端。 我们将使用RabbitMQ提供的Java客户端。
下载客户端库及其依赖项（SLF4J API和SLF4J Simple）。 将这些文件复制到工作目录中，并沿着教程Java文件复制。
请注意SLF4J Simple对于教程来说已经足够了，但是您应该在生产环境中使用像Logback这样的完整日志库。
（RabbitMQ Java客户端也位于中央Maven仓库中，具有groupId com.rabbitmq和artifactId amqp-client。）

***

现在我们有Java客户端及其依赖关系，我们可以编写一些代码。
Sending

![](http://www.rabbitmq.com/img/tutorials/sending.png)

我们会调用我们的消息发布者（发送者）发送和我们的消息使用者（接收者）Recv。 发布者将连接到RabbitMQ，发送一条消息，然后退出。

在Send.java中，我们需要导入一些类：
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Channel;
设置类并且命名队列：
public class Send {
  private final static String QUEUE_NAME = "hello";

  public static void main(String[] argv)
      throws java.io.IOException {
      ...
  }
} 
那么我们可以创建一个到服务器的连接：
ConnectionFactory factory = new ConnectionFactory();
factory.setHost("localhost");
Connection connection = factory.newConnection();
Channel channel = connection.createChannel();
Connection抽象出套接字连接，并为我们处理协议版本协商和身份验证等。 在这里，我们连接到本地机器上的代理 - 因此是本地主机。 如果我们想连接到另一台机器上的代理，我们只需在此指定其名称或IP地址。
接下来我们创建一个Channel，这是大部分用于完成任务的API驻留的地方。
发送，我们必须为声明一个发送消息队列; 那么我们可以将消息发布到队列中：
channel.queueDeclare(QUEUE_NAME, false, false, false, null);
String message = "Hello World!";
channel.basicPublish("", QUEUE_NAME, null, message.getBytes());
System.out.println(" [x] Sent '" + message + "'");
声明一个队列是幂等的 - 只有当它不存在时才会被创建。 消息内容是一个字节数组，所以你可以编码任何你喜欢的地方。
最后我们关闭Channel和Connection
channel.close();
connection.close();
发送不起作用！
如果这是您第一次使用RabbitMQ，并且您没有看到“已发送”消息，那么您可能会抓耳挠腮，想知道会出现什么问题。 也许Broker启动时没有足够的可用磁盘空间（默认情况下它至少需要200 MB空闲空间），因此拒绝接受消息。 检查Broker日志文件以确认并在必要时减少限制。 配置文件文档将告诉你如何设置disk_free_limit。

Receiving
这就是我们的publisher。 我们的消费者推送来自RabbitMQ的消息，因此与发布单个消息的发布者不同，我们将继续运行以收听消息并将其打印出来。

![](http://www.rabbitmq.com/img/tutorials/receiving.png)

代码（在Recv.java中）与Send有几乎相同的导入：
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Consumer;
import com.rabbitmq.client.DefaultConsumer;
附加的DefaultConsumer是一个实现Consumer接口的类，我们将使用它来缓存由服务器推送给我们的消息。
设置与发布者相同; 我们打开一个Connection和一个Channel，并声明我们将要使用的队列。 请注意，这与Sender发布到的队列相匹配。

public class Recv {
  private final static String QUEUE_NAME = "hello";

  public static void main(String[] argv)
      throws java.io.IOException,
             java.lang.InterruptedException {

    ConnectionFactory factory = new ConnectionFactory();
    factory.setHost("localhost");
    Connection connection = factory.newConnection();
    Channel channel = connection.createChannel();

    channel.queueDeclare(QUEUE_NAME, false, false, false, null);
    System.out.println(" [*] Waiting for messages. To exit press CTRL+C");
    ...
    }
}

请注意，我们也在这里声明队列。 因为我们可能会在发布者之前启动消费者，所以我们希望在我们尝试使用消息之前确保队列已存在。
我们即将告诉服务器将队列中的消息传递给我们。 由于它会异步推送消息，因此我们以对象的形式提供回调，这将缓冲消息，直到我们准备好使用它们。 这是一个DefaultConsumer子类的作用。

Consumer consumer = new DefaultConsumer(channel) {
  @Override
  public void handleDelivery(String consumerTag, Envelope envelope,
                             AMQP.BasicProperties properties, byte[] body)
      throws IOException {
    String message = new String(body, "UTF-8");
    System.out.println(" [x] Received '" + message + "'");
  }
};
channel.basicConsume(QUEUE_NAME, true, consumer);


遇到的问题总结：
1、端口问题：在网页中连接需要用到15672端口，在程序中要用5672，并且在官方文档中加入以下三句代码用来设置端口和用户名。

        factory.setPort(5672);
        factory.setUsername("admin");
        factory.setPassword("admin");

2、权限问题，设置好第一步后，再次连接会发现继续报错：

Caused by: com.rabbitmq.client.ShutdownSignalException: connection error; protocol method: #method<connection.close>(reply-code=530, reply-text=NOT_ALLOWED - access to vhost '/' refused for user 'admin', class-id=10, method-id=40)

这是因为用户没有读写权限。需要加入权限

首先查看用户权限：sudo rabbitmqctl list_users列出所有用户。

其次对想要修改权限的用户执行:sudo rabbitmqctl set_permissions -p / 用户 '.*' '.*' '.*'

再次运行例程就OK了

