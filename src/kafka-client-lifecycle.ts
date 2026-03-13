import {
  OnApplicationBootstrap,
  OnApplicationShutdown,
} from "@nestjs/common";
import { Admin, Consumer, Producer } from "kafkajs";

export type KafkaClientInstance = Consumer | Producer | Admin;

export type KafkaClientLifecycleOptions = {
  autoConnect?: boolean;
};

export class KafkaClientLifecycle
  implements OnApplicationBootstrap, OnApplicationShutdown
{
  constructor(
    private readonly client: KafkaClientInstance,
    private readonly options: KafkaClientLifecycleOptions = {},
  ) {}

  async onApplicationBootstrap() {
    if (this.options.autoConnect ?? true) {
      await this.client.connect();
    }
  }

  async onApplicationShutdown() {
    try {
      await this.client.disconnect();
    } catch {
      /* ignore */
    }
  }
}
