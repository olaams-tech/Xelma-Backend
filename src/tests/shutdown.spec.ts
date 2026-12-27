import { EventEmitter } from 'events';
import { Server as HttpServer } from 'http';

// Mock dependencies that would otherwise attempt real connections or polling
jest.mock('../socket', () => ({
  initializeSocket: jest.fn().mockResolvedValue(undefined),
  initWebSocket: jest.fn().mockResolvedValue(undefined),
  closeWebSocket: jest.fn(),
}));
jest.mock('../services/oracle', () => ({
  __esModule: true,
  default: {
    startPolling: jest.fn(),
    stopPolling: jest.fn(),
    getPriceString: jest.fn().mockReturnValue('0.123'),
  },
}));
jest.mock('../services/scheduler.service', () => ({
  __esModule: true,
  default: { start: jest.fn(), stop: jest.fn() },
}));
jest.mock('../services/round-scheduler.service', () => ({
  __esModule: true,
  default: { start: jest.fn(), stop: jest.fn() },
}));
jest.mock('../services/oracle.service', () => ({
  __esModule: true,
  default: { start: jest.fn(), stop: jest.fn() },
}));
jest.mock('../services/memory-housekeeping.service', () => ({
  __esModule: true,
  default: { start: jest.fn(), stop: jest.fn() },
}));
jest.mock('../services/websocket.service', () => ({
  emitPriceUpdate: jest.fn(),
  initialize: jest.fn(),
}));
jest.mock('../lib/prisma', () => ({
  prisma: {
    $disconnect: jest.fn().mockResolvedValue(undefined),
  },
}));
jest.mock('../utils/logger', () => ({
  info: jest.fn(),
  error: jest.fn(),
  warn: jest.fn(),
  debug: jest.fn(),
}));
jest.mock('../config/preflight', () => ({
  assertPreflightOrExit: jest.fn(),
}));
jest.mock('../utils/bindings-validator', () => ({
  resolveBindingsPolicy: jest.fn(() => 'warn'),
  formatBindingsReport: jest.fn(() => 'mock'),
  validateVendoredBindings: jest.fn(() => ({
    ok: true,
    errors: [],
    warnings: [],
    remediation: [],
    info: { vendorPath: 'mock', packageName: 'mock', specCommitSha: 'mock', expectedCommitSha: 'mock', specMethods: [] },
  })),
}));

import {
  createApp,
  startServer,
  shutdown,
  getShutdownTimeoutMs,
  SHUTDOWN_TIMEOUT_MS,
} from '../index';
import { startServer as startHackathonServer } from '../server';
import { closeWebSocket } from '../socket';
import { prisma } from '../lib/prisma';
import schedulerService from '../services/scheduler.service';
import roundSchedulerService from '../services/round-scheduler.service';
import oracleService from '../services/oracle.service';
import priceOracle from '../services/oracle';
import memoryHousekeepingService from '../services/memory-housekeeping.service';
import logger from '../utils/logger';
import { installShutdownHandlers } from '../utils/graceful-shutdown';

// Merged coverage: base graceful-shutdown hooks plus the PR's bounded shutdown helper.
const closeWebSocketMock = closeWebSocket as jest.Mock;
const disconnectMock = prisma.$disconnect as jest.Mock;

async function waitForExit(exit: jest.Mock): Promise<void> {
  for (let i = 0; i < 200 && exit.mock.calls.length === 0; i += 1) {
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

describe('Graceful Shutdown', () => {
  let originalEnv: NodeJS.ProcessEnv;

  beforeEach(() => {
    originalEnv = process.env;
    process.env = { ...originalEnv, PORT: '0' }; // Use random port for tests
  });

  afterEach(() => {
    process.env = originalEnv;
    jest.clearAllMocks();
  });

  it('full entrypoint: startServer cleans up sockets, background services, HTTP and Prisma', async () => {
    const app = createApp();
    const { httpServer, cleanup } = await startServer(app);

    expect(httpServer).toBeInstanceOf(HttpServer);
    expect(httpServer.listening).toBe(true);

    await cleanup();

    expect(httpServer.listening).toBe(false);
    expect(closeWebSocketMock).toHaveBeenCalledTimes(1);
    expect(priceOracle.stopPolling).toHaveBeenCalled();
    expect(roundSchedulerService.stop).toHaveBeenCalled();
    expect(oracleService.stop).toHaveBeenCalled();
    expect(schedulerService.stop).toHaveBeenCalled();
    expect(disconnectMock).toHaveBeenCalled();
  });

  it('hackathon entrypoint: startServer runs the same cleanup hooks', async () => {
    const { httpServer, cleanup } = await startHackathonServer();

    expect(httpServer).toBeInstanceOf(HttpServer);
    expect(httpServer.listening).toBe(true);
    expect(memoryHousekeepingService.start).toHaveBeenCalled();

    await cleanup();

    expect(httpServer.listening).toBe(false);
    expect(memoryHousekeepingService.stop).toHaveBeenCalled();
    expect(closeWebSocketMock).toHaveBeenCalledTimes(1);
    expect(priceOracle.stopPolling).toHaveBeenCalled();
    expect(roundSchedulerService.stop).toHaveBeenCalled();
    expect(oracleService.stop).toHaveBeenCalled();
    expect(schedulerService.stop).toHaveBeenCalled();
    expect(disconnectMock).toHaveBeenCalled();
  });

  it.each(['full', 'hackathon'] as const)(
    'SIGTERM closes Socket.IO timers and HTTP for the %s entrypoint',
    async (entrypoint) => {
      const { httpServer, cleanup } =
        entrypoint === 'full'
          ? await startServer(createApp())
          : await startHackathonServer();

      const signalSource = new EventEmitter();
      const exit = jest.fn();
      const uninstall = installShutdownHandlers(cleanup, { signalSource, exit });

      signalSource.emit('SIGTERM', 'SIGTERM');
      await waitForExit(exit);

      expect(exit).toHaveBeenCalledWith(0);
      expect(httpServer.listening).toBe(false);
      expect(closeWebSocketMock).toHaveBeenCalledTimes(1);
      expect(disconnectMock).toHaveBeenCalled();

      uninstall();
      expect(signalSource.listenerCount('SIGTERM')).toBe(0);
    },
  );

  it('exits non-zero and logs the hung step when cleanup never resolves', async () => {
    const exit = jest.fn();
    const startedAt = Date.now();

    await shutdown(
      (reportStep) => {
        reportStep('prisma.$disconnect');
        return new Promise<void>(() => {});
      },
      { timeoutMs: 20, exit },
    );

    expect(Date.now() - startedAt).toBeLessThan(1000);
    expect(exit).toHaveBeenCalledWith(1);
    expect(logger.error).toHaveBeenCalledWith(
      expect.stringContaining('prisma.$disconnect'),
      expect.objectContaining({ step: 'prisma.$disconnect', timeoutMs: 20 }),
    );
  });

  it('exits zero when cleanup finishes within the timeout', async () => {
    const exit = jest.fn();
    const cleanup = jest.fn().mockResolvedValue(undefined);

    await shutdown(cleanup, { timeoutMs: 100, exit });

    expect(cleanup).toHaveBeenCalledTimes(1);
    expect(exit).toHaveBeenCalledWith(0);
    expect(logger.error).not.toHaveBeenCalled();
  });

  it('exits non-zero when cleanup rejects', async () => {
    const exit = jest.fn();

    await shutdown(async () => {
      throw new Error('disconnect failed');
    }, { timeoutMs: 100, exit });

    expect(exit).toHaveBeenCalledWith(1);
    expect(logger.error).toHaveBeenCalledWith(
      'Graceful shutdown failed',
      expect.objectContaining({ error: 'disconnect failed' }),
    );
  });

  it('defaults SHUTDOWN_TIMEOUT_MS to 10000 and honors the env override', () => {
    const original = process.env.SHUTDOWN_TIMEOUT_MS;
    try {
      delete process.env.SHUTDOWN_TIMEOUT_MS;
      expect(SHUTDOWN_TIMEOUT_MS).toBe(10000);
      expect(getShutdownTimeoutMs()).toBe(10000);

      process.env.SHUTDOWN_TIMEOUT_MS = '250';
      expect(getShutdownTimeoutMs()).toBe(250);

      process.env.SHUTDOWN_TIMEOUT_MS = 'not-a-number';
      expect(getShutdownTimeoutMs()).toBe(10000);
    } finally {
      if (original === undefined) delete process.env.SHUTDOWN_TIMEOUT_MS;
      else process.env.SHUTDOWN_TIMEOUT_MS = original;
    }
  });
});
