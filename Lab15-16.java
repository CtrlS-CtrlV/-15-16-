import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class Lab15 {

    public static void main(String[] args) throws InterruptedException, ExecutionException {
        System.out.println("=== ПОЧАТОК ЛАБОРАТОРНОЇ РОБОТИ №15-16 ===");

        // --- ЗАВДАННЯ 1: ExecutorService ---
        System.out.println("\n--- 1. ExecutorService (Fixed Thread Pool) ---");
        // Створюємо пул з 4 потоків
        ExecutorService executor = Executors.newFixedThreadPool(4);
        List<Callable<String>> tasks = new ArrayList<>();
        
        // Створюємо 5 задач
        for (int i = 1; i <= 5; i++) {
            final int taskId = i;
            tasks.add(() -> {
                TimeUnit.MILLISECONDS.sleep(100); // Імітація роботи
                return "Task-" + taskId + " (Thread: " + Thread.currentThread().getName() + ")";
            });
        }

        // Виконуємо всі задачі та збираємо результати
        List<Future<String>> futures = executor.invokeAll(tasks);
        for (Future<String> f : futures) {
            System.out.println("Результат: " + f.get());
        }
        executor.shutdown();


        // --- ЗАВДАННЯ 2: Concurrent Collections ---
        System.out.println("\n--- 2. Конкурентні колекції (CopyOnWriteArrayList vs ArrayList) ---");
        demonstrateCollections();


        // --- ЗАВДАННЯ 3: CompletableFuture (Ланцюжки) ---
        System.out.println("\n--- 3. CompletableFuture (Композиція) ---");
        
        // Асинхронна задача 1: Отримання ціни
        CompletableFuture<Integer> futurePrice = CompletableFuture.supplyAsync(() -> {
            System.out.println("Отримання ціни товару... (Thread: " + Thread.currentThread().getName() + ")");
            sleep(500);
            return 100;
        });

        // Асинхронна задача 2: Отримання курсу
        CompletableFuture<Double> futureRate = CompletableFuture.supplyAsync(() -> {
            System.out.println("Отримання курсу валют... (Thread: " + Thread.currentThread().getName() + ")");
            sleep(500);
            return 1.2;
        });

        // thenCombine - комбінуємо результати, коли обидва готові
        CompletableFuture<String> combinedFuture = futurePrice.thenCombine(futureRate, (price, rate) -> {
            return "Фінальна ціна: " + (price * rate) + " грн";
        });

        System.out.println(combinedFuture.join()); // Чекаємо результат


        // --- ЗАВДАННЯ 4: Timeouts та Exceptions ---
        System.out.println("\n--- 4. Таймаути та обробка помилок ---");
        CompletableFuture<String> slowTask = CompletableFuture.supplyAsync(() -> {
            sleep(2000); // Довга задача (2 сек)
            return "Успіх!";
        });

        // Встановлюємо таймаут 1 секунду
        String result = slowTask
                .orTimeout(1, TimeUnit.SECONDS) // Таймаут 1 сек (Java 9+)
                .exceptionally(ex -> "TIMEOUT ERROR: Задача виконувалася задовго!")
                .join();

        System.out.println("Результат задачі з таймаутом: " + result);


        // --- ЗАВДАННЯ 5: Оцінка масштабованості ---
        System.out.println("\n--- 5. Оцінка масштабованості ---");
        measurePerformance(10);   // Мале навантаження
        measurePerformance(1000); // Велике навантаження

        System.out.println("\n=== ЗАВЕРШЕНО УСПІШНО ===");
    }

    // Метод для Завдання 2
    private static void demonstrateCollections() throws InterruptedException {
        // Сценарій: Багато потоків пишуть в один список
        
        // 1. Звичайна колекція (ArrayList) - НЕБЕЗПЕЧНО
        List<Integer> unsafeList = new ArrayList<>();
        runConcurrentWrites(unsafeList);
        System.out.println("ArrayList size (очікуємо 2000): " + unsafeList.size() + 
                           (unsafeList.size() < 2000 ? " -> ВТРАТА ДАНИХ!" : ""));

        // 2. Конкурентна колекція (CopyOnWriteArrayList) - БЕЗПЕЧНО
        List<Integer> safeList = new CopyOnWriteArrayList<>();
        runConcurrentWrites(safeList);
        System.out.println("CopyOnWriteArrayList size (очікуємо 2000): " + safeList.size() + " -> ОК");
    }

    private static void runConcurrentWrites(List<Integer> list) throws InterruptedException {
        ExecutorService pool = Executors.newFixedThreadPool(10);
        for (int i = 0; i < 2000; i++) {
            pool.submit(() -> list.add(1));
        }
        pool.shutdown();
        pool.awaitTermination(2, TimeUnit.SECONDS);
    }

    // Метод для Завдання 5
    private static void measurePerformance(int taskCount) {
        long start = System.currentTimeMillis();
        // WorkStealingPool автоматично адаптується під кількість ядер
        ExecutorService pool = Executors.newWorkStealingPool(); 
        
        List<Callable<Integer>> tasks = IntStream.range(0, taskCount)
                .mapToObj(i -> (Callable<Integer>) () -> i * i)
                .collect(Collectors.toList());
        
        try {
            pool.invokeAll(tasks);
        } catch (InterruptedException e) { e.printStackTrace(); }
        
        long end = System.currentTimeMillis();
        System.out.println("Час виконання " + taskCount + " задач: " + (end - start) + " мс");
        pool.shutdown();
    }

    private static void sleep(int ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) {}
    }
}
