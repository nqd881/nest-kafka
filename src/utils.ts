import { InjectionToken } from "@nestjs/common";
import { Kafka } from "kafkajs";
import {
  DEFAULT_KAFKA_ADMIN_NAME,
  DEFAULT_KAFKA_CONSUMER_NAME,
  DEFAULT_KAFKA_NAME,
  DEFAULT_KAFKA_PRODUCER_NAME,
} from "./const";

const resolveKafkaToken = (name: string = DEFAULT_KAFKA_NAME) => {
  return name === DEFAULT_KAFKA_NAME ? Kafka : `[Kafka]${name}`;
};

export const getKafkaToken = (
  kafka: string = DEFAULT_KAFKA_NAME,
): InjectionToken => {
  return resolveKafkaToken(kafka);
};

const resolveScopedToken = (
  prefix: string,
  kafka: string | undefined,
  fallbackKafkaName: string,
  name?: string,
): string => {
  const kafkaName = kafka ?? fallbackKafkaName;
  const scopedName = name ?? "default";
  return `${prefix}${kafkaName}:${scopedName}`;
};

export const getConsumerToken = (
  consumer?: string,
  kafka?: string,
): InjectionToken => {
  return resolveScopedToken(
    "[KafkaConsumer]",
    kafka,
    DEFAULT_KAFKA_NAME,
    consumer ?? DEFAULT_KAFKA_CONSUMER_NAME,
  );
};

export const getConsumerLifecycleToken = (
  consumer?: string,
  kafka?: string,
): InjectionToken => {
  return resolveScopedToken(
    "[KafkaConsumerLifecycle]",
    kafka,
    DEFAULT_KAFKA_NAME,
    consumer ?? DEFAULT_KAFKA_CONSUMER_NAME,
  );
};

export const getConsumerOptionsToken = (
  consumer?: string,
  kafka?: string,
): InjectionToken => {
  return resolveScopedToken(
    "[KafkaConsumerOptions]",
    kafka,
    DEFAULT_KAFKA_NAME,
    consumer ?? DEFAULT_KAFKA_CONSUMER_NAME,
  );
};

export const getProducerToken = (
  producer?: string,
  kafka?: string,
): InjectionToken => {
  return resolveScopedToken(
    "[KafkaProducer]",
    kafka,
    DEFAULT_KAFKA_NAME,
    producer ?? DEFAULT_KAFKA_PRODUCER_NAME,
  );
};

export const getProducerLifecycleToken = (
  producer?: string,
  kafka?: string,
): InjectionToken => {
  return resolveScopedToken(
    "[KafkaProducerLifecycle]",
    kafka,
    DEFAULT_KAFKA_NAME,
    producer ?? DEFAULT_KAFKA_PRODUCER_NAME,
  );
};

export const getProducerOptionsToken = (
  producer?: string,
  kafka?: string,
): InjectionToken => {
  return resolveScopedToken(
    "[KafkaProducerOptions]",
    kafka,
    DEFAULT_KAFKA_NAME,
    producer ?? DEFAULT_KAFKA_PRODUCER_NAME,
  );
};

export const getAdminToken = (
  admin?: string,
  kafka?: string,
): InjectionToken => {
  return resolveScopedToken(
    "[KafkaAdmin]",
    kafka,
    DEFAULT_KAFKA_NAME,
    admin ?? DEFAULT_KAFKA_ADMIN_NAME,
  );
};

export const getAdminLifecycleToken = (
  admin?: string,
  kafka?: string,
): InjectionToken => {
  return resolveScopedToken(
    "[KafkaAdminLifecycle]",
    kafka,
    DEFAULT_KAFKA_NAME,
    admin ?? DEFAULT_KAFKA_ADMIN_NAME,
  );
};

export const getAdminOptionsToken = (
  admin?: string,
  kafka?: string,
): InjectionToken => {
  return resolveScopedToken(
    "[KafkaAdminOptions]",
    kafka,
    DEFAULT_KAFKA_NAME,
    admin ?? DEFAULT_KAFKA_ADMIN_NAME,
  );
};

export const getLoggerToken = (
  kafka: string = DEFAULT_KAFKA_NAME,
): InjectionToken => {
  return `[KafkaLogger]${kafka}`;
};
