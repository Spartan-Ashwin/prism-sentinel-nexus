import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.LongAdder;

public class Stress10K {
    public static void main(String[] args) throws Exception {
        long seatId = args.length > 0 ? Long.parseLong(args[0]) : 16L;
        int totalRequests = args.length > 1 ? Integer.parseInt(args[1]) : 10_000;
        int inFlight = args.length > 2 ? Integer.parseInt(args[2]) : 200;

        URI uri = URI.create("http://localhost:8080/api/v1/bookings/reserve/" + seatId);
        HttpClient client = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofSeconds(10))
                .build();

        Semaphore limiter = new Semaphore(inFlight);
        Map<Integer, LongAdder> statusCounts = new ConcurrentHashMap<>();
        LongAdder errors = new LongAdder();
        long[] latenciesMs = new long[totalRequests];

        System.out.printf("Running %,d requests (%d in-flight) on Seat %d | Cores: %d | OS: %s%n",
                totalRequests, inFlight, seatId,
                Runtime.getRuntime().availableProcessors(),
                System.getProperty("os.name"));

        long suiteStart = System.nanoTime();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < totalRequests; i++) {
                final int idx = i;
                limiter.acquire();
                executor.submit(() -> {
                    long reqStart = System.nanoTime();
                    try {
                        HttpRequest req = HttpRequest.newBuilder(uri)
                                .timeout(Duration.ofSeconds(15))
                                .POST(HttpRequest.BodyPublishers.noBody())
                                .build();
                        HttpResponse<Void> resp = client.send(req, HttpResponse.BodyHandlers.discarding());
                        statusCounts.computeIfAbsent(resp.statusCode(), k -> new LongAdder()).increment();
                    } catch (Exception e) {
                        errors.increment();
                    } finally {
                        latenciesMs[idx] = (System.nanoTime() - reqStart) / 1_000_000L;
                        limiter.release();
                    }
                });
            }
        }
        long totalMs = (System.nanoTime() - suiteStart) / 1_000_000L;

        Arrays.sort(latenciesMs);
        double rps = totalRequests / (totalMs / 1000.0);
        long p50 = latenciesMs[(int) (totalRequests * 0.50)];
        long p95 = latenciesMs[(int) (totalRequests * 0.95)];
        long p99 = latenciesMs[(int) (totalRequests * 0.99)];
        long max = latenciesMs[totalRequests - 1];

        System.out.println("=== Results ===");
        System.out.printf("Total time: %.2f s | Throughput: %.1f req/s%n", totalMs / 1000.0, rps);
        System.out.printf("Latency (ms) -> p50: %d ms | p95: %d ms | p99: %d ms | max: %d ms%n", p50, p95, p99, max);
        new TreeMap<>(statusCounts).forEach((code, count) ->
                System.out.printf("HTTP %d: %d%n", code, count.sum()));
        if (errors.sum() > 0) {
            System.out.printf("Client/Network errors: %d%n", errors.sum());
        }
    }
}