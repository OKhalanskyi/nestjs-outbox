import { Module, type DynamicModule, type Provider } from '@nestjs/common';
import { OUTBOX_OPTIONS, OUTBOX_STORE, OUTBOX_TRANSPORT } from './constants.js';
import type { OutboxModuleAsyncOptions, OutboxModuleOptions } from './interfaces.js';
import { OutboxRelayService } from './outbox-relay.service.js';
import { OutboxService } from './outbox.service.js';

@Module({})
export class OutboxModule {
  static forRoot(options: OutboxModuleOptions): DynamicModule {
    const isGlobal = options.isGlobal ?? true;

    const providers: Provider[] = [
      {
        provide: OUTBOX_OPTIONS,
        useValue: options,
      },
      {
        provide: OUTBOX_STORE,
        useValue: options.store,
      },
      {
        provide: OUTBOX_TRANSPORT,
        useValue: options.transport,
      },
      OutboxService,
      OutboxRelayService,
    ];

    return {
      global: isGlobal,
      module: OutboxModule,
      providers,
      exports: [OUTBOX_STORE, OUTBOX_TRANSPORT, OUTBOX_OPTIONS, OutboxService, OutboxRelayService],
    };
  }

  static forRootAsync(options: OutboxModuleAsyncOptions): DynamicModule {
    const isGlobal = options.isGlobal ?? true;

    const providers: Provider[] = [
      {
        provide: OUTBOX_OPTIONS,
        useFactory: options.useFactory,
        inject: options.inject ?? [],
      },
      {
        provide: OUTBOX_STORE,
        useFactory: (opts: OutboxModuleOptions) => opts.store,
        inject: [OUTBOX_OPTIONS],
      },
      {
        provide: OUTBOX_TRANSPORT,
        useFactory: (opts: OutboxModuleOptions) => opts.transport,
        inject: [OUTBOX_OPTIONS],
      },
      OutboxService,
      OutboxRelayService,
    ];

    return {
      global: isGlobal,
      module: OutboxModule,
      imports: options.imports ?? [],
      providers,
      exports: [OUTBOX_STORE, OUTBOX_TRANSPORT, OUTBOX_OPTIONS, OutboxService, OutboxRelayService],
    };
  }
}
