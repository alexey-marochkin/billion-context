# Billion Context — DevOS

Русскоязычный форк для DeepSeek Harness. Использует [billion-context](https://github.com/ranxianglei/billion-context) и [acp-kernel](https://github.com/ranxianglei/acp-kernel) автора ranxianglei. Лицензия и дополнительное условие об указании авторства — в [LICENSE](https://github.com/alexey-marochkin/billion-context/blob/master/LICENSE).

В менеджере DSH удалите исходный `billion-context`, установите `@devos-dsh/billion-context` из npm и полностью перезапустите DSH. Не подключайте одновременно обе сборки или второй механизм сжатия. Обновляйте пакет через DSH. Для первой проверки используйте отдельный чат.

Перед первым запросом с меньшим контекстным окном (включая отключение 1M у Astra) плагин по необходимости запрашивает резюме старых фрагментов у предыдущей модели. Готовые блоки сохраняются по мере выполнения. Сжатие расходует квоту провайдера и не гарантирует, что вся история поместится в новое окно.

- `/acp` — проверить состояние после первого сообщения.
- `/compact 200k` — попробовать сократить историю до 200 тысяч токенов.
- `/compact model provider/model` — выбрать доверенную модель для обработки фрагментов чата.
- `/compact model auto` — вернуться к автоматическому выбору.

[Руководство и разбор ошибок](https://github.com/alexey-marochkin/billion-context/blob/master/README.ru.md)
