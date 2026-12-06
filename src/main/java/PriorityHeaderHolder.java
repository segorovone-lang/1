/**
 * Хранит приоритет сообщения в ThreadLocal, чтобы к нему мог получить
 * доступ {@link PriorityAwareStickyPartitioner} из потока продюсера.
 *
 * Класс отсутствовал в исходном коде customPartitioner — добавлен,
 * чтобы модуль компилировался и тестировался.
 */
public final class PriorityHeaderHolder {

    private static final ThreadLocal<Integer> PRIORITY = new ThreadLocal<>();

    private PriorityHeaderHolder() {
    }

    public static void setPriority(Integer priority) {
        if (priority != null && priority != 1 && priority != 2) {
            throw new IllegalArgumentException("Unsupported priority: " + priority);
        }
        PRIORITY.set(priority);
    }

    public static Integer getPriority() {
        return PRIORITY.get();
    }

    /** Обязателен вызов в finally после send(), иначе приоритет «утечёт» в следующие сообщения. */
    public static void clear() {
        PRIORITY.remove();
    }
}
