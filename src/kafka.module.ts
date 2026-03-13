import {
  DynamicModule,
  InjectionToken,
  Module,
  ModuleMetadata,
  Provider,
} from "@nestjs/common";
import { Kafka } from "kafkajs";
import {
  DEFAULT_KAFKA_ADMIN_NAME,
  DEFAULT_KAFKA_CONSUMER_NAME,
  DEFAULT_KAFKA_NAME,
  DEFAULT_KAFKA_PRODUCER_NAME,
} from "./const";
import { KafkaCoreModule } from "./kafka-core.module";
import {
  KafkaClientInstance,
  KafkaClientLifecycle,
  KafkaClientLifecycleOptions,
} from "./kafka-client-lifecycle";
import {
  AdminRegisterAsyncOptions,
  AdminRegisterOptions,
  AdminRegisterOptionsFactory,
  ConsumerRegisterAsyncOptions,
  ConsumerRegisterOptions,
  ConsumerRegisterOptionsFactory,
  KafkaModuleAsyncOptions,
  KafkaModuleOptions,
  ProducerRegisterAsyncOptions,
  ProducerRegisterOptions,
  ProducerRegisterOptionsFactory,
} from "./kafka-options";
import {
  getAdminToken,
  getAdminLifecycleToken,
  getAdminOptionsToken,
  getConsumerToken,
  getConsumerLifecycleToken,
  getConsumerOptionsToken,
  getKafkaToken,
  getLoggerToken,
  getProducerToken,
  getProducerLifecycleToken,
  getProducerOptionsToken,
} from "./utils";

@Module({})
export class KafkaModule {
  static forRoot(options: KafkaModuleOptions): DynamicModule {
    return {
      module: KafkaModule,
      imports: [KafkaCoreModule.forRoot(options)],
    };
  }

  static forRootAsync(options: KafkaModuleAsyncOptions): DynamicModule {
    return {
      module: KafkaModule,
      imports: [KafkaCoreModule.forRootAsync(options)],
    };
  }

  static registerConsumer(consumer: ConsumerRegisterOptions): DynamicModule {
    return KafkaModule.registerConsumers([consumer]);
  }

  static registerConsumers(
    consumers: ConsumerRegisterOptions[],
    kafka?: string,
  ): DynamicModule {
    const consumerProviders: Provider[] = [];
    const consumerOptionsProviders: Provider[] = [];
    const lifecycleProviders: Provider[] = [];

    consumers.forEach((consumerOpts) => {
      consumerOpts = KafkaModule.mergeConsumerRegisterOptions(consumerOpts);
      const consumerName = consumerOpts.name ?? DEFAULT_KAFKA_CONSUMER_NAME;
      const effectiveKafka = consumerOpts.kafka ?? kafka ?? DEFAULT_KAFKA_NAME;
      const merged = KafkaModule.mergeConsumerRegisterOptions({
        ...consumerOpts,
        name: consumerName,
        kafka: effectiveKafka,
      });
      const optionsToken = getConsumerOptionsToken(
        consumerName,
        effectiveKafka,
      );

      consumerOptionsProviders.push(
        KafkaModule.createRegisterOptionsValueProvider(optionsToken, merged),
      );
      const consumerProvider: Provider = {
        provide: getConsumerToken(consumerName, effectiveKafka),
        useFactory: async (
          kafkaClient: Kafka,
          options: ConsumerRegisterOptions,
        ) => {
          const consumer = kafkaClient.consumer(options.config);

          return consumer;
        },
        inject: [getKafkaToken(effectiveKafka), optionsToken],
      };

      consumerProviders.push(consumerProvider);
      lifecycleProviders.push(
        KafkaModule.createLifecycleProvider(
          consumerProvider.provide,
          getConsumerLifecycleToken(consumerName, effectiveKafka),
          optionsToken,
        ),
      );
    });

    return {
      module: KafkaModule,
      providers: [
        ...consumerOptionsProviders,
        ...consumerProviders,
        ...lifecycleProviders,
      ],
      exports: [...consumerProviders],
    };
  }

  static registerConsumerAsync(
    options: ConsumerRegisterAsyncOptions,
  ): DynamicModule {
    return KafkaModule.registerConsumersAsync([options]);
  }

  static registerConsumersAsync(
    optionsList: ConsumerRegisterAsyncOptions[],
    defaultKafka?: string,
  ): DynamicModule {
    const providers: Provider[] = [];
    const exports: Provider[] = [];
    const imports = new Set<NonNullable<ModuleMetadata["imports"]>[number]>();
    const identitySet = new Set<string>();

    optionsList.forEach((options, index) => {
      options.imports?.forEach((item) => imports.add(item));

      const providerKafka = options.kafka ?? defaultKafka ?? DEFAULT_KAFKA_NAME;
      const providerName = options.name ?? DEFAULT_KAFKA_CONSUMER_NAME;
      const identityKey = `${providerKafka}:${providerName}`;

      if (identitySet.has(identityKey)) {
        throw new Error(
          `Duplicate consumer async registration: kafka=${providerKafka}, name=${providerName}`,
        );
      }
      identitySet.add(identityKey);

      const optionsToken = getConsumerOptionsToken(providerName, providerKafka);
      const asyncProviders = this.createConsumerRegisterOptionsProvider(
        options,
        optionsToken,
      );

      const consumerProvider: Provider = {
        provide: getConsumerToken(providerName, providerKafka),
        useFactory: async (
          kafkaClient: Kafka,
          rawOptions: ConsumerRegisterOptions,
        ) => {
          if (rawOptions.name && rawOptions.name !== providerName) {
            throw new Error(
              `Consumer name mismatch: ${rawOptions.name} != ${providerName}`,
            );
          }
          if (rawOptions.kafka && rawOptions.kafka !== providerKafka) {
            throw new Error(
              `Consumer kafka mismatch: ${rawOptions.kafka} != ${providerKafka}`,
            );
          }

          const merged = KafkaModule.mergeConsumerRegisterOptions({
            ...rawOptions,
            name: providerName,
            kafka: providerKafka,
          });

          const consumer = kafkaClient.consumer(merged.config);

          return consumer;
        },
        inject: [getKafkaToken(providerKafka), optionsToken],
      };

      const lifecycleProvider = KafkaModule.createLifecycleProvider(
        consumerProvider.provide,
        getConsumerLifecycleToken(providerName, providerKafka),
        optionsToken,
      );

      providers.push(...asyncProviders, consumerProvider, lifecycleProvider);
      exports.push(consumerProvider);
    });

    return {
      module: KafkaModule,
      imports: Array.from(imports),
      providers,
      exports,
    };
  }

  static registerProducer(producer: ProducerRegisterOptions): DynamicModule {
    return KafkaModule.registerProducers([producer]);
  }

  static registerProducers(
    producers: ProducerRegisterOptions[],
    kafka?: string,
  ): DynamicModule {
    const producerProviders: Provider[] = [];
    const producerOptionsProviders: Provider[] = [];
    const lifecycleProviders: Provider[] = [];

    producers.forEach((producerOpts) => {
      producerOpts = KafkaModule.mergeProducerRegisterOptions(producerOpts);
      const producerName = producerOpts.name ?? DEFAULT_KAFKA_PRODUCER_NAME;
      const effectiveKafka = producerOpts.kafka ?? kafka ?? DEFAULT_KAFKA_NAME;
      const token = getProducerToken(producerName, effectiveKafka);
      const optionsToken = getProducerOptionsToken(
        producerName,
        effectiveKafka,
      );

      producerOptionsProviders.push(
        KafkaModule.createRegisterOptionsValueProvider(
          optionsToken,
          producerOpts,
        ),
      );
      const provider: Provider = {
        provide: token,
        useFactory: async (
          kafkaClient: Kafka,
          options: ProducerRegisterOptions,
        ) => {
          const producer = kafkaClient.producer(options.config);

          return producer;
        },
        inject: [getKafkaToken(effectiveKafka), optionsToken],
      };

      producerProviders.push(provider);
      lifecycleProviders.push(
        KafkaModule.createLifecycleProvider(
          provider.provide,
          getProducerLifecycleToken(producerName, effectiveKafka),
          optionsToken,
        ),
      );
    });

    return {
      module: KafkaModule,
      providers: [
        ...producerOptionsProviders,
        ...producerProviders,
        ...lifecycleProviders,
      ],
      exports: [...producerProviders],
    };
  }

  static registerProducerAsync(
    options: ProducerRegisterAsyncOptions,
  ): DynamicModule {
    const providerKafka = options.kafka ?? DEFAULT_KAFKA_NAME;
    const providerName = options.name ?? DEFAULT_KAFKA_PRODUCER_NAME;
    const optionsToken = getProducerOptionsToken(providerName, providerKafka);
    const asyncProviders = this.createProducerRegisterOptionsProvider(
      options,
      optionsToken,
    );

    const producerProvider: Provider = {
      provide: getProducerToken(providerName, providerKafka),
      useFactory: async (
        kafkaClient: Kafka,
        rawOptions: ProducerRegisterOptions,
      ) => {
        if (rawOptions.name && rawOptions.name !== providerName) {
          throw new Error(
            `Producer name mismatch: ${rawOptions.name} != ${providerName}`,
          );
        }
        if (rawOptions.kafka && rawOptions.kafka !== providerKafka) {
          throw new Error(
            `Producer kafka mismatch: ${rawOptions.kafka} != ${providerKafka}`,
          );
        }

        const merged = KafkaModule.mergeProducerRegisterOptions({
          ...rawOptions,
          name: providerName,
          kafka: providerKafka,
        });

        const producer = kafkaClient.producer(merged.config);

        return producer;
      },
      inject: [getKafkaToken(providerKafka), optionsToken],
    };

    const lifecycleProvider = KafkaModule.createLifecycleProvider(
      producerProvider.provide,
      getProducerLifecycleToken(providerName, providerKafka),
      optionsToken,
    );

    return {
      module: KafkaModule,
      imports: options.imports || [],
      providers: [...asyncProviders, producerProvider, lifecycleProvider],
      exports: [producerProvider],
    };
  }

  static registerAdmin(admin: AdminRegisterOptions = {}): DynamicModule {
    return KafkaModule.registerAdmins([admin]);
  }

  static registerAdmins(
    admins: AdminRegisterOptions[],
    kafka?: string,
  ): DynamicModule {
    const adminProviders: Provider[] = [];
    const adminOptionsProviders: Provider[] = [];
    const lifecycleProviders: Provider[] = [];

    admins.forEach((adminOpts) => {
      adminOpts = KafkaModule.mergeAdminRegisterOptions(adminOpts);
      const adminName = adminOpts.name ?? DEFAULT_KAFKA_ADMIN_NAME;
      const effectiveKafka = adminOpts.kafka ?? kafka ?? DEFAULT_KAFKA_NAME;
      const token = getAdminToken(adminName, effectiveKafka);
      const optionsToken = getAdminOptionsToken(adminName, effectiveKafka);

      adminOptionsProviders.push(
        KafkaModule.createRegisterOptionsValueProvider(optionsToken, adminOpts),
      );
      const provider: Provider = {
        provide: token,
        useFactory: async (
          kafkaClient: Kafka,
          options: AdminRegisterOptions,
        ) => {
          const admin = kafkaClient.admin(options.config);

          return admin;
        },
        inject: [getKafkaToken(effectiveKafka), optionsToken],
      };

      adminProviders.push(provider);
      lifecycleProviders.push(
        KafkaModule.createLifecycleProvider(
          provider.provide,
          getAdminLifecycleToken(adminName, effectiveKafka),
          optionsToken,
        ),
      );
    });

    return {
      module: KafkaModule,
      providers: [
        ...adminOptionsProviders,
        ...adminProviders,
        ...lifecycleProviders,
      ],
      exports: [...adminProviders],
    };
  }

  static registerAdminAsync(options: AdminRegisterAsyncOptions): DynamicModule {
    const providerKafka = options.kafka ?? DEFAULT_KAFKA_NAME;
    const providerName = options.name ?? DEFAULT_KAFKA_ADMIN_NAME;
    const optionsToken = getAdminOptionsToken(providerName, providerKafka);
    const asyncProviders = this.createAdminRegisterOptionsProvider(
      options,
      optionsToken,
    );

    const adminProvider: Provider = {
      provide: getAdminToken(providerName, providerKafka),
      useFactory: async (
        kafkaClient: Kafka,
        rawOptions: AdminRegisterOptions,
      ) => {
        if (rawOptions.name && rawOptions.name !== providerName) {
          throw new Error(
            `Admin name mismatch: ${rawOptions.name} != ${providerName}`,
          );
        }
        if (rawOptions.kafka && rawOptions.kafka !== providerKafka) {
          throw new Error(
            `Admin kafka mismatch: ${rawOptions.kafka} != ${providerKafka}`,
          );
        }

        const merged = KafkaModule.mergeAdminRegisterOptions({
          ...rawOptions,
          name: providerName,
          kafka: providerKafka,
        });

        const admin = kafkaClient.admin(merged.config);

        return admin;
      },
      inject: [getKafkaToken(providerKafka), optionsToken],
    };

    const lifecycleProvider = KafkaModule.createLifecycleProvider(
      adminProvider.provide,
      getAdminLifecycleToken(providerName, providerKafka),
      optionsToken,
    );

    return {
      module: KafkaModule,
      imports: options.imports || [],
      providers: [...asyncProviders, adminProvider, lifecycleProvider],
      exports: [adminProvider],
    };
  }

  static registerLogger(kafka?: string): DynamicModule {
    const provider: Provider = {
      provide: getLoggerToken(kafka as string | undefined),
      useFactory: (kafkaClient: Kafka) => {
        return kafkaClient.logger();
      },
      inject: [getKafkaToken(kafka)],
    };

    return {
      module: KafkaModule,
      providers: [provider],
      exports: [provider],
    };
  }

  private static createConsumerRegisterOptionsProvider(
    options: ConsumerRegisterAsyncOptions,
    optionsToken: InjectionToken,
  ): Provider[] {
    if (!options.useFactory && !options.useClass && !options.useExisting) {
      throw new Error("Invalid consumer async options");
    }

    if (options.useFactory) {
      return [
        {
          provide: optionsToken,
          useFactory: options.useFactory,
          inject: options.inject || [],
        },
      ];
    }

    const providers: Provider[] = [];
    const useConsumerFactory = options.useClass || options.useExisting;

    if (options.useClass) {
      providers.push({
        provide: options.useClass,
        useClass: options.useClass,
      });
    }

    providers.push({
      provide: optionsToken,
      useFactory: (factory: ConsumerRegisterOptionsFactory) => {
        return factory.createConsumerOptions();
      },
      inject: [useConsumerFactory!],
    });

    return providers;
  }

  private static createProducerRegisterOptionsProvider(
    options: ProducerRegisterAsyncOptions,
    optionsToken: InjectionToken,
  ): Provider[] {
    if (!options.useFactory && !options.useClass && !options.useExisting) {
      throw new Error("Invalid producer async options");
    }

    if (options.useFactory) {
      return [
        {
          provide: optionsToken,
          useFactory: options.useFactory,
          inject: options.inject || [],
        },
      ];
    }

    const providers: Provider[] = [];
    const useProducerFactory = options.useClass || options.useExisting;

    if (options.useClass) {
      providers.push({
        provide: options.useClass,
        useClass: options.useClass,
      });
    }

    providers.push({
      provide: optionsToken,
      useFactory: (factory: ProducerRegisterOptionsFactory) => {
        return factory.createProducerOptions();
      },
      inject: [useProducerFactory!],
    });

    return providers;
  }

  private static createAdminRegisterOptionsProvider(
    options: AdminRegisterAsyncOptions,
    optionsToken: InjectionToken,
  ): Provider[] {
    if (!options.useFactory && !options.useClass && !options.useExisting) {
      throw new Error("Invalid admin async options");
    }

    if (options.useFactory) {
      return [
        {
          provide: optionsToken,
          useFactory: options.useFactory,
          inject: options.inject || [],
        },
      ];
    }

    const providers: Provider[] = [];
    const useAdminFactory = options.useClass || options.useExisting;

    if (options.useClass) {
      providers.push({
        provide: options.useClass,
        useClass: options.useClass,
      });
    }

    providers.push({
      provide: optionsToken,
      useFactory: (factory: AdminRegisterOptionsFactory) => {
        return factory.createAdminOptions();
      },
      inject: [useAdminFactory!],
    });

    return providers;
  }

  private static mergeConsumerRegisterOptions(
    options: ConsumerRegisterOptions,
  ): ConsumerRegisterOptions {
    const defaultOpts: Partial<ConsumerRegisterOptions> = {
      autoConnect: true,
    };

    return {
      ...defaultOpts,
      ...options,
    };
  }

  private static mergeProducerRegisterOptions(
    options: ProducerRegisterOptions,
  ): ProducerRegisterOptions {
    const defaultOpts: Partial<ProducerRegisterOptions> = {
      autoConnect: true,
    };

    return {
      ...defaultOpts,
      ...options,
    };
  }

  private static mergeAdminRegisterOptions(
    options: AdminRegisterOptions,
  ): AdminRegisterOptions {
    const defaultOpts: Partial<AdminRegisterOptions> = {
      autoConnect: true,
    };

    return {
      ...defaultOpts,
      ...options,
    };
  }

  private static createRegisterOptionsValueProvider<T>(
    optionsToken: InjectionToken,
    options: T,
  ): Provider {
    return {
      provide: optionsToken,
      useValue: options,
    };
  }

  private static createLifecycleProvider(
    clientToken: InjectionToken,
    lifecycleToken: InjectionToken,
    optionsToken: InjectionToken,
  ): Provider {
    return {
      provide: lifecycleToken,
      useFactory: (
        client: KafkaClientInstance,
        options: KafkaClientLifecycleOptions,
      ) =>
        new KafkaClientLifecycle(client, {
          autoConnect: options?.autoConnect,
        }),
      inject: [clientToken, optionsToken],
    };
  }
}
