// Таймер не удерживает процесс после тестов. При утечке серверов завершаем именно этот файл с ошибкой.
import { basename } from 'node:path';
import { writeSync } from 'node:fs';

const file = basename(process.argv[1] ?? '');
if (process.env.NODE_TEST_CONTEXT && file.endsWith('.test.ts')) {
    setTimeout(() => {
        const resources = process.getActiveResourcesInfo().join(', ');
        writeSync(2, `[ci-tests] ${file}: превышен лимит 5 минут; ресурсы: ${resources}\n`);
        process.exit(1);
    }, 300_000).unref();
}
