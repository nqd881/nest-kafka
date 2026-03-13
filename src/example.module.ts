import { Module } from "@nestjs/common";
import { KafkaModule } from "./kafka.module";
import { InjectConsumer, InjectProducer, InjectLogger } from "./decorators";
import { Consumer, Producer, Logger, logLevel } from "kafkajs";

class ChatConsumerService {
  constructor(
    @InjectConsumer("chat-consumer", "primary")
    private readonly consumer: Consumer,
    @InjectLogger("primary") private readonly logger: Logger,
  ) {
    this.setup();
  }

  private async setup() {
    await this.consumer.subscribe({ topic: "chat-events", fromBeginning: true });
    await this.consumer.run({
      eachMessage: async ({ message }) => {
        this.logger.info("chat event", { value: message.value?.toString() });
      },
    });
  }
}

class ChatProducerService {
  constructor(
    @InjectProducer("chat-producer", "primary")
    private readonly producer: Producer,
  ) {}

  async publish(text: string) {
    await this.producer.send({
      topic: "chat-events",
      messages: [{ value: text }],
    });
  }
}

@Module({
  imports: [
    KafkaModule.forRoot({
      kafka: "primary",
      config: {
        clientId: "chat-service",
        brokers: ["localhost:9092"],
        logLevel: logLevel.ERROR,
      },
    }),
    KafkaModule.registerConsumers(
      [
        {
          name: "chat-consumer",
          config: { groupId: "chat-group" },
        },
      ],
      "primary",
    ),
    KafkaModule.registerProducers(
      [
        {
          name: "chat-producer",
          config: {},
        },
      ],
      "primary",
    ),
    KafkaModule.registerLogger("primary"),
  ],
  providers: [ChatConsumerService, ChatProducerService],
  exports: [ChatProducerService],
})
export class KafkaExampleModule {}
