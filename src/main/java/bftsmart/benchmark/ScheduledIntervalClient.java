package bftsmart.benchmark;

import bftsmart.tom.ServiceProxy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.*;
import java.util.Queue;

/**
 * @author robin
 */
public class ScheduledIntervalClient {
	private static final Logger measurementLogger = LoggerFactory.getLogger("measurement");
	private static int initialClientId;
	private static byte[] request;


	public static void main(String[] args) throws InterruptedException {
		if (args.length != 5) {
			System.out.println("USAGE: bftsmart.benchmark.ConsensusThroughputClient <initial client id> " +
					"<pool size> <request interval by ns> <request size> <test duration by ms>");
			System.exit(-1);
		}

		initialClientId = Integer.parseInt(args[0]);
		int threadPoolSize = Integer.parseInt(args[1]);
		int request_interval = Integer.parseInt(args[2]);
		int requestSize = Integer.parseInt(args[3]);
		int testDuration = Integer.parseInt(args[4]);
		Client[] clients = new Client[threadPoolSize];
		Queue<Runnable> taskQueue = new ConcurrentLinkedQueue<>();
		ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
		ExecutorService executor = Executors.newFixedThreadPool(threadPoolSize);

		request = new byte[requestSize];
		for (int i = 0; i < requestSize; i++) {
			request[i] = (byte) i;
		}

		CountDownLatch latch = new CountDownLatch(threadPoolSize);
		for (int i = 0; i < threadPoolSize; i++) {
			final int idx = i;
			final int clientId = initialClientId + i;
			executor.submit(()->{
				clients[idx] = new Client(clientId);
				latch.countDown();
			});
		}

		latch.await();

		for (int i = 0; i < threadPoolSize; i++) {
			taskQueue.offer(clients[i]);
		}

		System.out.println("Executing experiment");

		scheduler.scheduleAtFixedRate(() -> executor.submit(()->{
            if (!taskQueue.isEmpty()) {
                Runnable task = taskQueue.poll();
                try {
                    task.run();
                } finally {
                    taskQueue.offer(task);
                }
            }

        }), 0, request_interval, java.util.concurrent.TimeUnit.NANOSECONDS);

		Thread.sleep(testDuration);
		scheduler.shutdownNow();
		try {
			scheduler.awaitTermination(5, TimeUnit.SECONDS);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		}
		executor.shutdown();
		try {
			if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
				executor.shutdownNow();  // 强制停止
			}
		} catch (InterruptedException e) {
			executor.shutdownNow();
			Thread.currentThread().interrupt();
		}

		for (Client client : clients) {
			client.close();
		}
	}

	private static class Client implements Runnable {
		private final int clientId;
		private final ServiceProxy proxy;

		public Client(int clientId) {
			this.clientId = clientId;
			proxy = new ServiceProxy(clientId);
		}

		@Override
		public void run() {
			long t1 = System.nanoTime();
			proxy.invokeOrdered(request);
			long t2 = System.nanoTime();
			measurementLogger.info("M: {}", t2-t1);
		}

		public void close() {
			proxy.close();
		}
	}
}
