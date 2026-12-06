import org.apache.kafka.clients.producer.Partitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.utils.Utils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Модульные тесты для {@link PriorityAwareStickyPartitioner} (исходник — файл "customPartitioner").
 * Тестируется только сам юнит: Cluster создаётся in-memory, внешних зависимостей нет.
 */
class PriorityAwareStickyPartitionerTest {

    private static final String TOPIC = "orders";
    private static final Node NODE = new Node(0, "localhost", 9092);

    private Partitioner partitioner;

    @BeforeEach
    void setUp() {
        partitioner = new PriorityAwareStickyPartitioner();
        partitioner.configure(Collections.emptyMap());
        PriorityHeaderHolder.clear();
    }

    @AfterEach
    void tearDown() {
        // ThreadLocal не должен «протекать» между тестами
        PriorityHeaderHolder.clear();
    }

    /** Кластер с партициями 0..partitions-1 для топика TOPIC, все доступны. */
    private static Cluster clusterWithPartitions(int partitions) {
        return clusterForTopic(TOPIC, partitions);
    }

    /** Кластер с партициями 0..partitions-1 для произвольного топика, все доступны. */
    private static Cluster clusterForTopic(String topic, int partitions) {
        List<PartitionInfo> infos = new ArrayList<>();
        for (int i = 0; i < partitions; i++) {
            infos.add(new PartitionInfo(topic, i, NODE, new Node[]{NODE}, new Node[]{NODE}));
        }
        return new Cluster("test-cluster", Collections.singletonList(NODE), infos,
                Collections.emptySet(), Collections.emptySet());
    }

    private int partition(String topic, byte[] keyBytes, Cluster cluster) {
        Object key = keyBytes == null ? null : new String(keyBytes, StandardCharsets.UTF_8);
        return partitioner.partition(topic, key, keyBytes, "value", "{}".getBytes(StandardCharsets.UTF_8), cluster);
    }

    /**
     * «Состаривает» lastSwitchTime топика, чтобы проверить переключение sticky-партиции
     * без реального ожидания switchIntervalMs (10 секунд).
     */
    @SuppressWarnings("unchecked")
    private void ageLastSwitchTime(String topic, long millisAgo) throws Exception {
        Field f = PriorityAwareStickyPartitioner.class.getDeclaredField("lastSwitchTime");
        f.setAccessible(true);
        ConcurrentHashMap<String, Long> map = (ConcurrentHashMap<String, Long>) f.get(partitioner);
        map.put(topic, System.currentTimeMillis() - millisAgo);
    }

    /** Инициализирует sticky-состояние топика (первый вызов partition) и возвращает выбранную партицию. */
    private int initSticky(String topic, Cluster cluster) {
        return partition(topic, null, cluster);
    }

    // ------------------------------------------------------------------
    // Приоритетные партиции (заголовок priority через ThreadLocal)
    // ------------------------------------------------------------------

    @Nested
    @DisplayName("Приоритетные сообщения")
    class PriorityRouting {

        @Test
        @DisplayName("priority=1 всегда идёт в партицию 0")
        void priorityOneGoesToPartitionZero() {
            PriorityHeaderHolder.setPriority(1);
            Cluster cluster = clusterWithPartitions(8);

            for (int i = 0; i < 5; i++) {
                assertEquals(0, partition(TOPIC, ("key-" + i).getBytes(), cluster));
            }
        }

        @Test
        @DisplayName("priority=2 всегда идёт в партицию 1")
        void priorityTwoGoesToPartitionOne() {
            PriorityHeaderHolder.setPriority(2);
            Cluster cluster = clusterWithPartitions(8);

            for (int i = 0; i < 5; i++) {
                assertEquals(1, partition(TOPIC, ("key-" + i).getBytes(), cluster));
            }
        }

        @Test
        @DisplayName("priority игнорирует ключ: даже с keyBytes сообщение идёт в приоритетную партицию")
        void priorityOverridesKeyHashing() {
            PriorityHeaderHolder.setPriority(1);
            Cluster cluster = clusterWithPartitions(8);

            assertEquals(0, partition(TOPIC, "some-key".getBytes(), cluster));
        }

        @Test
        @DisplayName("Неподдерживаемый приоритет (3) бросает IllegalArgumentException")
        void unsupportedPriorityThrows() {
            // Holder валидирует значение на set, а partitioner — при маршрутизации.
            // Проверяем поведение partitioner'а, минуя валидацию holder'а напрямую невозможно,
            // поэтому убеждаемся, что Holder отклоняет 3 и 0.
            assertThrows(IllegalArgumentException.class, () -> PriorityHeaderHolder.setPriority(3));
            assertThrows(IllegalArgumentException.class, () -> PriorityHeaderHolder.setPriority(0));
            assertThrows(IllegalArgumentException.class, () -> PriorityHeaderHolder.setPriority(-1));
        }

        @Test
        @DisplayName("После clear() приоритет не влияет на маршрутизацию")
        void clearedPriorityFallsBackToNormalRouting() {
            PriorityHeaderHolder.setPriority(1);
            PriorityHeaderHolder.clear();
            Cluster cluster = clusterWithPartitions(8);

            int p = partition(TOPIC, "any-key".getBytes(), cluster);
            assertTrue(p >= 2 && p <= 7, "Ожидалась обычная партиция 2..7, получена " + p);
        }
    }

    // ------------------------------------------------------------------
    // Хэширование по ключу (гарантия порядка для одинаковых ключей)
    // ------------------------------------------------------------------

    @Nested
    @DisplayName("Сообщения с ключом")
    class KeyedMessages {

        @Test
        @DisplayName("Один и тот же ключ всегда попадает в одну и ту же партицию")
        void sameKeyAlwaysSamePartition() {
            Cluster cluster = clusterWithPartitions(8);
            byte[] key = "user-42".getBytes(StandardCharsets.UTF_8);

            int first = partition(TOPIC, key, cluster);
            for (int i = 0; i < 20; i++) {
                assertEquals(first, partition(TOPIC, key, cluster));
            }
        }

        @Test
        @DisplayName("Ключевые сообщения никогда не попадают в приоритетные партиции 0 и 1")
        void keyedMessagesStayInNormalRange() {
            Cluster cluster = clusterWithPartitions(8);

            for (int i = 0; i < 200; i++) {
                int p = partition(TOPIC, ("key-" + i).getBytes(StandardCharsets.UTF_8), cluster);
                assertTrue(p >= 2 && p <= 7, "Партиция " + p + " вне диапазона 2..7");
            }
        }

        @Test
        @DisplayName("Разные ключи распределяются по нескольким партициям (не в одну)")
        void differentKeysSpreadAcrossPartitions() {
            Cluster cluster = clusterWithPartitions(8);
            Set<Integer> used = new HashSet<>();

            for (int i = 0; i < 500; i++) {
                used.add(partition(TOPIC, ("key-" + i).getBytes(StandardCharsets.UTF_8), cluster));
            }

            assertTrue(used.size() > 1, "Все ключи попали в одну партицию: " + used);
            // и все использованные — только обычные партиции
            assertTrue(used.stream().allMatch(p -> p >= 2 && p <= 7));
        }

        @Test
        @DisplayName("Результат совпадает с murmur2-хэшем, взятым из доступных normal-партиций")
        void matchesMurmur2AgainstAvailablePartitions() {
            // В кластере доступны только партиции 2, 4, 6 (остальные офлайн)
            List<PartitionInfo> infos = List.of(
                    new PartitionInfo(TOPIC, 2, NODE, new Node[]{NODE}, new Node[]{NODE}),
                    new PartitionInfo(TOPIC, 4, NODE, new Node[]{NODE}, new Node[]{NODE}),
                    new PartitionInfo(TOPIC, 6, NODE, new Node[]{NODE}, new Node[]{NODE})
            );
            Cluster cluster = new Cluster("test-cluster", Collections.singletonList(NODE), infos,
                    Collections.emptySet(), Collections.emptySet());

            byte[] key = "order-1".getBytes(StandardCharsets.UTF_8);
            int hash = (int) Utils.toPositive(Utils.murmur2(key));
            int expected = 2 + (hash % 3) * 2; // список [2,4,6] отсортирован

            assertEquals(expected, partition(TOPIC, key, cluster));
        }
    }

    // ------------------------------------------------------------------
    // Sticky-режим (сообщения без ключа)
    // ------------------------------------------------------------------

    @Nested
    @DisplayName("Sticky-режим (без ключа)")
    class StickyMode {

        @Test
        @DisplayName("В пределах интервала переключения все сообщения идут в одну партицию")
        void stickyKeepsSamePartitionWithinInterval() {
            Cluster cluster = clusterWithPartitions(8);

            int first = partition(TOPIC, null, cluster);
            for (int i = 0; i < 50; i++) {
                assertEquals(first, partition(TOPIC, null, cluster),
                        "Sticky-режим нарушен: ожидается та же партиция в пределах 10 сек");
            }
            assertTrue(first >= 2 && first <= 7);
        }

        @Test
        @DisplayName("Sticky не использует приоритетные партиции 0 и 1")
        void stickyStaysInNormalRange() {
            Cluster cluster = clusterWithPartitions(8);

            for (int i = 0; i < 100; i++) {
                int p = partition(TOPIC, null, cluster);
                assertTrue(p >= 2 && p <= 7, "Партиция " + p + " вне диапазона 2..7");
            }
        }

        @Test
        @DisplayName("После истечения switchInterval происходит переключение на следующую партицию")
        void switchesPartitionAfterInterval() throws Exception {
            Cluster cluster = clusterWithPartitions(8);

            // Первый вызов инициализирует sticky-состояние (lastSwitchTime == null -> переход)
            int first = initSticky(TOPIC, cluster);
            // В пределах интервала партиция не меняется
            assertEquals(first, partition(TOPIC, null, cluster));

            // «Состариваем» lastSwitchTime на интервал+ — должен произойти переход
            ageLastSwitchTime(TOPIC, 10_001);
            int second = partition(TOPIC, null, cluster);

            assertNotEquals(first, second,
                    "По истечении switchIntervalMs должна выбраться следующая партиция");
            assertTrue(second >= 2 && second <= 7);
        }

        @Test
        @DisplayName("Переключения цикличны: за 6 интервалов пройдены все 6 обычных партиций")
        void stickyCyclesThroughAllNormalPartitions() throws Exception {
            Cluster cluster = clusterWithPartitions(8);
            Set<Integer> visited = new HashSet<>();

            visited.add(initSticky(TOPIC, cluster));
            for (int i = 0; i < 5; i++) {
                ageLastSwitchTime(TOPIC, 10_001);
                visited.add(partition(TOPIC, null, cluster));
            }

            assertEquals(Set.of(2, 3, 4, 5, 6, 7), visited,
                    "Sticky-режим должен по очереди обойти все обычные партиции 2..7");
        }

        @Test
        @DisplayName("После полного цикла из 6 переходов счётчик возвращается к исходному индексу")
        void stickyCounterWrapsAroundModuloSize() throws Exception {
            Cluster cluster = clusterWithPartitions(8);

            int first = initSticky(TOPIC, cluster); // idx: 0 -> 1 (первый вызов всегда переключает)

            for (int i = 0; i < 5; i++) { // ещё 5 переходов => всего 6, полный цикл modulo 6
                ageLastSwitchTime(TOPIC, 10_001);
                partition(TOPIC, null, cluster);
            }

            AtomicInteger idx = readCurrentIndex(TOPIC);
            assertEquals((1 + 5) % 6, idx.get(), "Счётчик должен циклически вернуться по модулю 6");

            // Следующий выбор БЕЗ перехода (в пределах интервала) даёт normalPartitions[0] = 2 —
            // начало списка обычных партиций, до которого счётчик дошёл полным циклом.
            ageLastSwitchTime(TOPIC, -10_000); // «свежая» метка времени -> перехода не будет
            int afterFullCycle = partition(TOPIC, null, cluster);
            assertEquals(2, afterFullCycle,
                    "Индекс обнулился циклом (idx=0), следующая партиция — первая из обычных");
        }

        @SuppressWarnings("unchecked")
        private AtomicInteger readCurrentIndex(String topic) throws Exception {
            Field f = PriorityAwareStickyPartitioner.class.getDeclaredField("currentPartitionIndex");
            f.setAccessible(true);
            ConcurrentHashMap<String, AtomicInteger> map =
                    (ConcurrentHashMap<String, AtomicInteger>) f.get(partitioner);
            return map.get(topic);
        }
    }

    // ------------------------------------------------------------------
    // Fallback и граничные случаи
    // ------------------------------------------------------------------

    @Nested
    @DisplayName("Fallback и граничные случаи")
    class EdgeCases {

        @Test
        @DisplayName("Нет доступных обычных партиций -> fallback в партицию 0")
        void noNormalPartitionsFallsBackToZero() {
            // Доступны только партиции 0 и 1 (приоритетные)
            List<PartitionInfo> infos = List.of(
                    new PartitionInfo(TOPIC, 0, NODE, new Node[]{NODE}, new Node[]{NODE}),
                    new PartitionInfo(TOPIC, 1, NODE, new Node[]{NODE}, new Node[]{NODE})
            );
            Cluster cluster = new Cluster("test-cluster", Collections.singletonList(NODE), infos,
                    Collections.emptySet(), Collections.emptySet());

            assertEquals(0, partition(TOPIC, "key".getBytes(StandardCharsets.UTF_8), cluster));
            assertEquals(0, partition(TOPIC, null, cluster));
        }

        @Test
        @DisplayName("Ни одной доступной партиции -> тоже fallback 0 (NPE не допускается)")
        void noAvailablePartitionsAtAllFallsBackToZero() {
            Cluster empty = new Cluster("test-cluster", Collections.singletonList(NODE),
                    Collections.emptyList(), Collections.emptySet(), Collections.emptySet());

            assertEquals(0, partition(TOPIC, "key".getBytes(StandardCharsets.UTF_8), empty));
        }

        @Test
        @DisplayName("Топики изолированы: sticky-индекс одного топика не влияет на другой")
        void stickyStateIsPerTopic() throws Exception {
            // topic-a имеет 8 партиций (normal 2..7), topic-b — только 3 (normal только 2)
            Cluster cluster = new Cluster("test-cluster", Collections.singletonList(NODE),
                    Stream.concat(
                            List.of(new PartitionInfo("topic-a", 0, NODE, new Node[]{NODE}, new Node[]{NODE}),
                                    new PartitionInfo("topic-a", 1, NODE, new Node[]{NODE}, new Node[]{NODE}),
                                    new PartitionInfo("topic-a", 2, NODE, new Node[]{NODE}, new Node[]{NODE}),
                                    new PartitionInfo("topic-a", 3, NODE, new Node[]{NODE}, new Node[]{NODE}),
                                    new PartitionInfo("topic-a", 4, NODE, new Node[]{NODE}, new Node[]{NODE})).stream(),
                            List.of(new PartitionInfo("topic-b", 0, NODE, new Node[]{NODE}, new Node[]{NODE}),
                                    new PartitionInfo("topic-b", 1, NODE, new Node[]{NODE}, new Node[]{NODE}),
                                    new PartitionInfo("topic-b", 2, NODE, new Node[]{NODE}, new Node[]{NODE})).stream())
                            .collect(Collectors.toList()),
                    Collections.emptySet(), Collections.emptySet());

            int a = partition("topic-a", null, cluster); // normal-партиции topic-a: [2,3,4]
            int b = partition("topic-b", null, cluster); // normal-партиция topic-b: [2]

            assertTrue(a >= 2 && a <= 4, "topic-a должен выбирать из своих партиций, получено " + a);
            assertEquals(2, b, "У topic-b доступна только одна normal-партиция (2)");

            // Изоляция состояния: у topic-a счётчик двигается, у topic-b всегда остаётся в индексе 0
            ageLastSwitchTime("topic-a", 10_001);
            int a2 = partition("topic-a", null, cluster);
            assertNotEquals(a, a2, "Счётчик topic-a должен переключиться");
            assertEquals(2, partition("topic-b", null, cluster),
                    "Состояние topic-b не должно зависеть от перемещений topic-a");
        }

        @Test
        @DisplayName("close() не бросает исключений, configure() принимает конфиги")
        void lifecycleMethodsAreSafe() {
            partitioner.close();
            partitioner.configure(Map.of("switch.interval.ms", "5000"));
        }
    }
}
