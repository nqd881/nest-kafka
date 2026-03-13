import { Inject } from "@nestjs/common";
import {
  getAdminToken,
  getConsumerToken,
  getKafkaToken,
  getProducerToken,
  getLoggerToken,
} from "./utils";

export const InjectKafka = (kafka?: string) => {
  return Inject(getKafkaToken(kafka));
};

export const InjectConsumer = (consumer?: string, kafka?: string) => {
  return Inject(getConsumerToken(consumer, kafka));
};

export const InjectProducer = (producer?: string, kafka?: string) => {
  return Inject(getProducerToken(producer, kafka));
};

export const InjectAdmin = (admin?: string, kafka?: string) => {
  return Inject(getAdminToken(admin, kafka));
};

export const InjectLogger = (kafka?: string) => {
  return Inject(getLoggerToken(kafka));
};
