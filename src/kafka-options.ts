import { ModuleMetadata, Type } from "@nestjs/common";
import {
  AdminConfig,
  ConsumerConfig,
  KafkaConfig,
  ProducerConfig,
} from "kafkajs";
import { KafkaClientLifecycleOptions } from "./kafka-client-lifecycle";

export interface KafkaModuleOptionsFactory {
  createKafkaModuleOptions(kafka?: string): KafkaModuleOptions;
}

export type KafkaRef = {
  kafka?: string;
};

export type KafkaResourceRef = KafkaRef & {
  name?: string;
};

export type KafkaModuleOptions = KafkaRef & {
  config: KafkaConfig;
};

export type KafkaModuleAsyncOptions = Pick<ModuleMetadata, "imports"> &
  KafkaRef & {
    useClass?: Type<KafkaModuleOptionsFactory>;
    useExisting?: Type<KafkaModuleOptionsFactory>;
    useFactory?: (
      ...args: any[]
    ) => Promise<KafkaModuleOptions> | KafkaModuleOptions;
    inject?: any[];
  };

export type ConsumerRegisterOptions = KafkaResourceRef &
  KafkaClientLifecycleOptions & {
    config: ConsumerConfig;
  };

export type ProducerRegisterOptions = KafkaResourceRef &
  KafkaClientLifecycleOptions & {
    config: ProducerConfig;
  };

export type AdminRegisterOptions = KafkaResourceRef &
  KafkaClientLifecycleOptions & {
    config?: AdminConfig;
  };

export interface ConsumerRegisterOptionsFactory {
  createConsumerOptions():
    | ConsumerRegisterOptions
    | Promise<ConsumerRegisterOptions>;
}

export type ConsumerRegisterAsyncOptions = KafkaResourceRef &
  Pick<ModuleMetadata, "imports"> & {
    useFactory?: (
      ...args: any[]
    ) => ConsumerRegisterOptions | Promise<ConsumerRegisterOptions>;
    useClass?: Type<ConsumerRegisterOptionsFactory>;
    useExisting?: Type<ConsumerRegisterOptionsFactory>;
    inject?: any[];
  };

export interface ProducerRegisterOptionsFactory {
  createProducerOptions():
    | ProducerRegisterOptions
    | Promise<ProducerRegisterOptions>;
}

export type ProducerRegisterAsyncOptions = KafkaResourceRef &
  Pick<ModuleMetadata, "imports"> & {
    useFactory?: (
      ...args: any[]
    ) => ProducerRegisterOptions | Promise<ProducerRegisterOptions>;
    useClass?: Type<ProducerRegisterOptionsFactory>;
    useExisting?: Type<ProducerRegisterOptionsFactory>;
    inject?: any[];
  };

export interface AdminRegisterOptionsFactory {
  createAdminOptions(): AdminRegisterOptions | Promise<AdminRegisterOptions>;
}

export type AdminRegisterAsyncOptions = KafkaResourceRef &
  Pick<ModuleMetadata, "imports"> & {
    useFactory?: (
      ...args: any[]
    ) => AdminRegisterOptions | Promise<AdminRegisterOptions>;
    useClass?: Type<AdminRegisterOptionsFactory>;
    useExisting?: Type<AdminRegisterOptionsFactory>;
    inject?: any[];
  };
