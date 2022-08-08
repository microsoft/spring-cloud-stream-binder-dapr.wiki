# Spring Cloud Stream developers, time for Dapr!

Hey, I wrote a [Spring Cloud Stream Binder for Dapr](https://github.com/microsoft/spring-cloud-stream-binder-dapr)(Dapr Binder). I would like to recommand you try this `Dapr Binder` to experience [Dapr](https://docs.dapr.io)'s [sidecar mode](https://docs.dapr.io/concepts/overview/#sidecar-architecture) with concise programming style of [Spring Cloud Stream](https://spring.io/projects/spring-cloud-stream), it can help your application get decoupled from those messaging middlewares and become as thin as possible. Let's walk through my `Dapr binder` and see how to use it.

## Introduction
This project combines `Dapr` and `Spring Cloud Stream`. For most developers, `Dapr` must have been heard long ago. 

First of all, `Dapr` is an event-driven, portable distributed application runtime, which provides the execution environment that distributed applications need to rely on.

As a runtime, `Dapr` can build our microservices on the cloud or edge computing, including multiple clouds such as Microsoft, Google, Amazon, Alibaba, etc., and provides a unified API interface call for applications upward, making `Dapr` supporting different programming languages and frameworks, it can be seen that one of `Dapr`'s visions is to build our microservices through any language, any framework, and anywhere.

`Dapr` also provides our developers with standard APIs and pluggable and replaceable components to organize various distributed capabilities for our applications, and encapsulate these distributed capabilities as runtimes to simplify distributed application development. 

And what `Spring Cloud Stream` actually does is to build a bridge between our application and middleware, and separate the logic of sending and receiving messages with specific middleware from the application, and these logics are ultimately provided by Binder. Binder shields the details of the underlying MQ message middleware, allowing our application to be decoupled from the specific message middleware.

In addition, `Spring Cloud Stream` abstracts the MQ in the Spring Cloud system and provides a unified API for sending and receiving messages, in order to simplify the development of messages in Spring Cloud applications.

In general, our project is to implement a `Dapr Binder` under the `Spring Cloud Stream` system to help our Application communicate with `Dapr`.

## Focus on business logic

If you ask me the greatest value `Dapr Binder` brings to developers, it must be able to make developers focus more on the development of business logic.

Let me use the following picture to demonstrate the benefits that `Dapr Binder` brings to us.
<p align="center">
  <img width="985" alt="image" src="https://user-images.githubusercontent.com/42743274/182803119-e905b73c-199f-4b19-b78c-4a4e31ecb8d0.png">
</p>
For an application that uses the native Kafka Client Dependency, its code will contain many parts that call the underlying client, and we need to care about how to call the underlying client. Different middleware has different calling methods.

After the introduction of `Spring Cloud Stream`, the unified API provided by `Spring Cloud Stream` and the existence of Binder corresponding to various middleware help our code and specific message middleware to be decoupled. We don't need to care how we call the underlying messaging middleware.

On this basis, we introduce our `Dapr Binder`, and we can communicate with any supported message middleware through a unified `Dapr Binder`, which further decouples our application and the library of specific message middleware. We don't need to care which message middleware we use to send and receive messages.

From the picture, we can see that `Dapr binder` is working hard to make our application thinner and and remove some parts that are not related to our business logic from our application step by step.

So our ultimate vision and goal is to make our developers focus more on our business logic development.
<p align="center">
  <img width="500" alt="image" src="https://user-images.githubusercontent.com/42743274/182814078-45fb0cdc-a2da-40ad-8a4c-ed395b692fa6.png">
</p>

How did we communicate with `Dapr`? In our `Dapr Binder`, we regard the entire `Dapr Sidecar` as an MQ. When sending messages, we call `Grpc`'s Client, and when receiving messages, we create a `Grpc`'s Server and open two interfaces to monitor `Dapr`'s calls. One is to tell `Dapr`, which topics have I subscribed to, and the other is to receive messages from the subscribed topics. This is what we at `Dapr Binder` do.

Finally, for Spring developers, we can use `Dapr` without learning new knowledge or new APIs. Through `Dapr Binder`, we can use `Dapr` and use various features of `Dapr` to reduce a lot of learning cost.

## It's time to do it

I will demonstrate how to use `Spring Cloud Stream Dapr Binder` to send messages to and receive messages from [Azure Event Hubs](https://docs.microsoft.com/azure/event-hubs/event-hubs-about) through `Dapr`.

### Run Dapr Sidecar
First of all, we need to prepare a yaml file to specify the `Dapr Pub/Sub brokers component`. Let's take `Azure Event Hubs` as an example, the yaml files corresponding to other components can refer to [here](https://docs.dapr.io/reference/components-reference/supported-pubsub/).
```yaml
apiVersion: dapr.io/v1alpha1
kind: Component
metadata:
  name: eventhubs-pubsub
spec:
  type: pubsub.azure.eventhubs
  version: v1
  metadata:
    - name: connectionString
      value: "<AZURE_CONNECTION_STRING>"
    - name: storageAccountName
      value: "<AZURE_STORAGE_ACCOUNT_NAME>"
    - name: storageAccountKey
      value: "<AZURE_STORAGE_ACCOUNT_KEY>"
    - name: storageContainerName
      value: "<AZURE_STORAGE_CONTAINER_NAME>"
```

Now we can run our `Dapr Sidecar` process. Maybe you may not have [Dapr CLI](https://docs.dapr.io/reference/cli/cli-overview/) installed, you can refer to [here](https://docs.dapr.io/getting-started/install-dapr-cli/).
```shell
dapr run --app-id dapr-sidecar --app-port 9090 --components-path ./components  --app-protocol grpc --dapr-grpc-port 50001
```

This command specifies:
- the id for your application with `--app-id dapr-sidecar`, used for service discovery.
- the port your application is listening on (default -1) with `--app-port 9090`.
- the path for components directory with `--components-path ./components`.
- the protocol (gRPC or HTTP) Dapr with `--app-protocol grpc` uses to talk to the application.
- the gRPC port for Dapr to listen on (default -1) with `--dapr-grpc-port 50001`

### Run Application
First, clone this project and deploy it into your local.

```shell
git clone git@github.com:microsoft/spring-cloud-stream-binder-dapr.git
./mvnw clean install
```

Then, we need to introduce the maven dependency of the project.
```xml
<dependency>
	<groupId>com.azure.spring</groupId>
	<artifactId>spring-cloud-starter-stream-dapr</artifactId>
	<version>1.0.0-SNAPSHOT</version>
</dependency>
```

In addition, let's modify the application.yaml file to specify the topic and component name for Pub/Sub.

```yaml
spring:
  cloud:
    stream:
      function:
        definition: supply;consume
      bindings:
        supply-out-0:
          destination: <AZURE_EVENTHUB_NAME>
        consume-in-0:
          destination: <AZURE_EVENTHUB_NAME>
      dapr:
        bindings:
          supply-out-0:
            producer:
              pubsubName: eventhubs-pubsub
          consume-in-0:
            consumer:
              pubsubName: eventhubs-pubsub
```

Finally, at the code level we only need to define two simple beans.

```java
@Bean
public Supplier<Message<String>> supply() {
	return () -> {
		return MessageBuilder.withPayload("hello world").build();
	};
}

@Bean
public Consumer<Message<String>> consume() {
	return message -> {
		LOGGER.info("Message received : {}", message.getPayload());
	};
}
```

So far, the work of our application has been completed, is it very simple? Now we can run our application to communicate with `Azure Event Hubs` via `Dapr`.

```
mvn spring-boot:run
```

## Welcome to join

Anyone who is interested can continue to browse the [github repo of my project](https://github.com/microsoft/spring-cloud-stream-binder-dapr), which contains rich samples and documentation to help you better understand this project. Your participation is very welcome.