// systemd ExecCondition: skip the importer only after a confirmed budget stop.
// Missing ledger means the initial import has not started.
import { readFile } from 'node:fs/promises';

const path = process.env.THREADSHELF_IMPORT_LEDGER?.trim();
if (!path) {
  console.error('[import:eligible] missing import ledger configuration');
  process.exit(255);
}
try {
  const ledger = JSON.parse(await readFile(path, 'utf8'));
  const until = ledger.budgetExhaustedUntil ?? 0;
  if (ledger.version !== 1 || !Number.isFinite(until) || until < 0) {
    throw new Error('invalid import ledger');
  }
  if (until > Date.now()) process.exit(1);
} catch (error) {
  if (error.code !== 'ENOENT') {
    console.error('[import:eligible] invalid or unreadable ledger');
    process.exit(255);
  }
}
