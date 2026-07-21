# Talk scenario

Доклад — одно production-расследование, а не каталог Spring Kafka API.

1. Сначала договориться, что business success шире Kafka commit.
2. Дать retry честную победу на transient timeout.
3. Сразу сломать обобщение permanent business error.
4. Показать physical price blocking retry на одной partition.
5. Исправить throughput retry topics и немедленно показать ordering trade-off.
6. Добавить DLT и признать его реальную пользу для main flow.
7. Поставить рядом Kafka health и business health — центральный reveal.
8. Углубить failure boundary: deserialization может произойти до listener.
9. Ввести classification как routing policy, не enum ради enum.
10. Попробовать простой replay и получить второй side effect.
11. Показать loop как операционную цену автоматизма без guard.
12. Собрать safe replay из stateful inbox, provider idempotency, dry-run, lock и audit.
13. Добавить owner/SLA и заменить DLT count на oldest unresolved age.
14. Закрыть reference architecture и checklist инженерных вопросов.

Spring API появляется только там, где меняет observable behavior. На каждом переходе аудитория сначала видит
сигнал/последствие, затем минимальный механизм, который его создаёт или исправляет.
