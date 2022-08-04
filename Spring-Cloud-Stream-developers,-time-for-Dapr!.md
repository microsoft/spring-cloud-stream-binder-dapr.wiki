# Spring Cloud Stream developers, time for Dapr!

Hey, i wrote a `Spring Cloud Stream Binder for Dapr`. It's time to use `Dapr` in your `Spring Cloud Stream` application.

## Introduction

This project combines `Dapr` and `Spring Cloud Stream`.For most developers, `Dapr` must have been heard long ago. 

`Dapr` is a portable, event-driven runtime that makes it easy for any developer to build resilient, stateless and stateful applications that run on the cloud and edge and embraces the diversity of languages and developer frameworks.

`Dapr` provides our developers with standard APIs and pluggable and replaceable components to organize various distributed capabilities for our applications, and encapsulate these distributed capabilities as runtimes to simplify distributed application development. 

![image](https://user-images.githubusercontent.com/42743274/182792498-60c4f352-1f24-4738-b34f-c6c87a0b071a.png)

And `Spring Cloud Stream`, which is used to build highly scalable event-driven microservices connected to MQ in the `Spring Cloud` system.

![image](https://user-images.githubusercontent.com/42743274/182792539-8993cd7d-cdc8-42ae-8b25-ae95ca790edc.png)

What `Spring Cloud Stream` actually does is to build a bridge between our application and middleware, and separate the logic of sending and receiving messages with specific middleware from the application, and these logics are ultimately provided by Binder.

In general, our project is to implement a Binder under the `Spring Cloud Stream` system to help our Application communicate with `Dapr`.

## Focus on business logic

If you ask me the greatest value `Spring Cloud Stream Dapr Binder` brings to developers, it must be able to make developers focus more on the development of business logic.

Let me use the following picture to demonstrate the benefits that `Spring Cloud Stream Dapr Binder` brings to us.

![image](https://user-images.githubusercontent.com/42743274/182792592-53f29736-7850-42f1-8728-257e7771306c.png)

For an application that uses the native Kafka Client Dependency, its code will contain many parts that call the underlying client, and we need to care about how to call the underlying client. Different middleware has different calling methods.

After the introduction of `Spring Cloud Stream`, the unified API provided by `SCS` and the existence of Binder corresponding to various middleware help our code and specific message middleware to be decoupled. We don't need to care how we call the underlying messaging middleware.

On this basis, we introduce our `SCS Dapr Binder`, and we can communicate with any supported message middleware through a unified Dapr Binder, which further decouples our application and the library of specific message middleware. We don't need to care which message middleware we use to send and receive messages.

From the picture, we can see that `Spring Cloud Stream Dapr Binder` is working hard to make our application thinner and and remove some parts that are not related to our business logic from our application step by step.

So our ultimate vision and goal is to make our developers focus more on our business logic development.

Finally, for Spring developers, we can use Dapr without learning new knowledge or new APIs. Through `Spring Cloud Stream Dapr Binder`, we can use Dapr and use various features of Dapr to reduce a lot of learning cost.

## It's time to do it

I will demonstrate how to use "Spring Cloud Stream Dapr Binder" to send messages to and receive messages from "Azure Event Hubs" through `Dapr`.

### Run Dapr Sidecar

First, we need to prepare a yaml file to specify the `Dapr Pub/sub brokers component`. Let's take `Azure Event Hubs` as an example, the yaml files corresponding to other components can refer to [here](https://docs.dapr.io/reference/components-reference/supported-pubsub/).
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

Now we can run our `Dapr Sidecar` process.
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

First of all, we need to introduce the maven dependency of the project.
```xml
<dependency>
	<groupId>com.azure.spring</groupId>
	<artifactId>spring-cloud-starter-stream-dapr</artifactId>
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