import { DynamicModule, Global, Module, Provider } from "@nestjs/common";
import { Kafka } from "kafkajs";
import { KAFKA_MODULE_OPTIONS } from "./const";
import {
  KafkaModuleAsyncOptions,
  KafkaModuleOptions,
  KafkaModuleOptionsFactory,
} from "./kafka-options";
import { getKafkaToken } from "./utils";

@Global()
@Module({})
export class KafkaCoreModule {
  static forRoot(options: KafkaModuleOptions): DynamicModule {
    const moduleOptionsProvider: Provider = {
      provide: KAFKA_MODULE_OPTIONS,
      useValue: options,
    };

    const kafkaProvider = this.createKafkaProvider(options.kafka);

    return {
      module: KafkaCoreModule,
      providers: [moduleOptionsProvider, kafkaProvider],
      exports: [kafkaProvider],
    };
  }

  static forRootAsync(options: KafkaModuleAsyncOptions): DynamicModule {
    const asyncProviders = this.createAsyncProviders(options);

    const kafkaProvider = this.createKafkaProvider(options.kafka);

    return {
      module: KafkaCoreModule,
      imports: options.imports,
      providers: [...asyncProviders, kafkaProvider],
      exports: [kafkaProvider],
    };
  }

  private static createKafkaProvider(kafka?: string): Provider {
    return {
      provide: getKafkaToken(kafka),
      useFactory: (moduleOptions: KafkaModuleOptions) => {
        return new Kafka(moduleOptions.config);
      },
      inject: [KAFKA_MODULE_OPTIONS],
    };
  }

  private static createAsyncProviders(
    options: KafkaModuleAsyncOptions,
  ): Provider[] {
    if (!options.useFactory && !options.useClass && !options.useExisting)
      throw new Error();

    if (options.useFactory) {
      return [
        {
          provide: KAFKA_MODULE_OPTIONS,
          useFactory: options.useFactory,
          inject: options.inject,
        },
      ];
    }

    const providers: Provider[] = [];

    if (options.useClass) {
      providers.push({
        provide: options.useClass,
        useClass: options.useClass,
      });
    }

    providers.push({
      provide: KAFKA_MODULE_OPTIONS,
      useFactory: (factory: KafkaModuleOptionsFactory) => {
        return factory.createKafkaModuleOptions(options.kafka);
      },
      inject: [(options.useClass || options.useExisting)!],
    });

    return providers;
  }
}
