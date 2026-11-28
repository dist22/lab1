-- Крок 10, вимога Д1: пріоритет задачі від 1 до 3 (3 — найвищий)
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS priority smallint NOT NULL DEFAULT 1;
ALTER TABLE tasks DROP CONSTRAINT IF EXISTS tasks_priority_check;
ALTER TABLE tasks ADD CONSTRAINT tasks_priority_check CHECK (priority BETWEEN 1 AND 3);
-- Індекс під порядок захоплення priority DESC, created_at лише для черги
CREATE INDEX IF NOT EXISTS ix_tasks_queue_priority ON tasks (priority DESC, created_at) WHERE status = 'queued';