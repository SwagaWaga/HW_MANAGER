-- ========================================================
-- 🏫 HOMEWORK BOT & WEBAPP: SUPABASE DATABASE SCHEMA
-- ========================================================

-- 1. Таблица пользователей (ученики и учителя школы)
CREATE TABLE IF NOT EXISTS public.users (
    id BIGINT PRIMARY KEY, -- Telegram User ID
    telegram_nick TEXT, -- Telegram username (например, @ivan_petrov)
    full_name TEXT, -- Настоящее ФИО (например, "Иван Петров")
    role TEXT DEFAULT 'student' CHECK (role IN ('student', 'moderator', 'admin')),
    class_name TEXT, -- NULL пока пользователь не прошёл верификацию или одобрение заявки (например: 10-А, 9-Б)
    is_verified BOOLEAN DEFAULT FALSE, -- Новые ученики проходят верификацию
    phone_hash TEXT, -- HMAC-SHA256 хэш номера телефона (исходный номер не хранится)
    verified_at TIMESTAMPTZ,
    last_seen_at TIMESTAMPTZ, -- Последний визит/активность (Mini App, Web, PWA или TG_BOT)
    last_platform TEXT DEFAULT 'TG_BOT', -- TG_APP | TG_BOT | Web | PWA
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

-- 2. Таблица домашних заданий
CREATE TABLE IF NOT EXISTS public.tasks (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id BIGINT REFERENCES public.users(id) ON DELETE SET NULL, -- Автор задания
    subject TEXT NOT NULL, -- Предмет (Алгебра, Физика, Химия и т.д.)
    description TEXT NOT NULL, -- Описание задания
    due_date DATE NOT NULL, -- Дата сдачи (ГГГГ-ММ-ДД)
    class_name TEXT NOT NULL, -- Для какого класса (обязательно без фолбэка)
    last_edited_by BIGINT REFERENCES public.users(id) ON DELETE SET NULL, -- Кто последний редактировал
    last_edited_by_name TEXT, -- Имя автора последней правки
    last_edited_at TIMESTAMPTZ, -- Дата последней правки
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- 3. Таблица настроек уведомлений пользователей
CREATE TABLE IF NOT EXISTS public.user_notification_prefs (
    user_id BIGINT PRIMARY KEY REFERENCES public.users(id) ON DELETE CASCADE,
    notify_08 BOOLEAN DEFAULT TRUE,
    notify_16 BOOLEAN DEFAULT TRUE,
    notify_18 BOOLEAN DEFAULT TRUE,
    notify_2days BOOLEAN DEFAULT TRUE,
    notify_weekly BOOLEAN DEFAULT TRUE,
    notify_today BOOLEAN DEFAULT TRUE,
    notify_tomorrow BOOLEAN DEFAULT TRUE,
    notify_overdue BOOLEAN DEFAULT TRUE,
    notify_custom BOOLEAN DEFAULT FALSE,
    custom_time TEXT DEFAULT '19:00',
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

-- 3. Таблица выполненных заданий учениками (отметка "Сдано")
CREATE TABLE IF NOT EXISTS public.user_completions (
    user_id BIGINT REFERENCES public.users(id) ON DELETE CASCADE,
    task_id BIGINT REFERENCES public.tasks(id) ON DELETE CASCADE,
    completed_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (user_id, task_id)
);

-- 4. Таблица прикрепленных материалов (фото учебника, страниц)
CREATE TABLE IF NOT EXISTS public.task_materials (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    task_id BIGINT REFERENCES public.tasks(id) ON DELETE CASCADE,
    file_id TEXT NOT NULL, -- Путь к файлу или URL
    caption TEXT, -- Подпись
    uploader_id BIGINT REFERENCES public.users(id) ON DELETE SET NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- 5. Таблица групповых чатов класса
CREATE TABLE IF NOT EXISTS public.group_chats (
    chat_id BIGINT PRIMARY KEY,
    title TEXT,
    chat_type TEXT DEFAULT 'group',
    class_name TEXT, -- NULL пока чат не привязан к классу через /setclass или верифицированного участника
    is_active INTEGER DEFAULT 1,
    remind_time TEXT DEFAULT '18:00',
    added_by BIGINT REFERENCES public.users(id) ON DELETE SET NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

-- Индексы для ускорения выборок
CREATE INDEX IF NOT EXISTS idx_tasks_due_date ON public.tasks(due_date);
CREATE INDEX IF NOT EXISTS idx_tasks_class ON public.tasks(class_name);
CREATE INDEX IF NOT EXISTS idx_completions_user ON public.user_completions(user_id);
CREATE INDEX IF NOT EXISTS idx_materials_task ON public.task_materials(task_id);
CREATE INDEX IF NOT EXISTS idx_group_chats_active ON public.group_chats(is_active);

-- Включение Row Level Security (RLS) для защиты данных
ALTER TABLE public.users ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.tasks ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.user_completions ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.task_materials ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.user_notification_prefs ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.group_chats ENABLE ROW LEVEL SECURITY;

-- Публичные политики для анонимного и сервисного доступа через API
DROP POLICY IF EXISTS "Allow select on users" ON public.users;
CREATE POLICY "Allow select on users" ON public.users FOR SELECT USING (true);
DROP POLICY IF EXISTS "Allow insert/update on users" ON public.users;
CREATE POLICY "Allow insert/update on users" ON public.users FOR ALL USING (true);

DROP POLICY IF EXISTS "Allow all on tasks" ON public.tasks;
CREATE POLICY "Allow all on tasks" ON public.tasks FOR ALL USING (true);
DROP POLICY IF EXISTS "Allow all on completions" ON public.user_completions;
CREATE POLICY "Allow all on completions" ON public.user_completions FOR ALL USING (true);
DROP POLICY IF EXISTS "Allow all on materials" ON public.task_materials;
CREATE POLICY "Allow all on materials" ON public.task_materials FOR ALL USING (true);
DROP POLICY IF EXISTS "Allow all on prefs" ON public.user_notification_prefs;
CREATE POLICY "Allow all on prefs" ON public.user_notification_prefs FOR ALL USING (true);
DROP POLICY IF EXISTS "Allow all on group_chats" ON public.group_chats;
CREATE POLICY "Allow all on group_chats" ON public.group_chats FOR ALL USING (true);

-- 6. Таблица событий аналитики (пассивные заходы, клики и команды TG-бота)
ALTER TABLE public.users
    ADD COLUMN IF NOT EXISTS last_seen_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS last_platform TEXT DEFAULT 'TG_BOT';

CREATE TABLE IF NOT EXISTS public.analytics_events (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id BIGINT REFERENCES public.users(id) ON DELETE CASCADE,
    platform TEXT NOT NULL DEFAULT 'Web',       -- 'TG_APP' | 'TG_BOT' | 'Web' | 'PWA'
    event_type TEXT NOT NULL DEFAULT 'click',   -- 'app_opened' | 'click' | 'visit' | 'leave' | 'bot_command' | 'bot_callback'
    action_key TEXT NOT NULL,
    label TEXT DEFAULT '',
    chat_type TEXT DEFAULT NULL,                -- 'private' | 'group' | 'supergroup' | NULL
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_sb_analytics_events_created_at ON public.analytics_events(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_sb_analytics_events_user_created ON public.analytics_events(user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_sb_analytics_events_platform_type ON public.analytics_events(platform, event_type);

ALTER TABLE public.analytics_events ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS "Allow all on analytics_events" ON public.analytics_events;
CREATE POLICY "Allow all on analytics_events" ON public.analytics_events FOR ALL USING (true);

-- 7. Мультикласс и верификация: безопасный Grandfathering 10-А + school_roster + join_requests + class_schedules + auth_tokens
CREATE TABLE IF NOT EXISTS public.group_chats (
    chat_id BIGINT PRIMARY KEY,
    title TEXT,
    chat_type TEXT DEFAULT 'group',
    class_name TEXT,
    is_active INTEGER DEFAULT 1,
    remind_time TEXT DEFAULT '18:00',
    added_by BIGINT REFERENCES public.users(id) ON DELETE SET NULL,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_group_chats_active ON public.group_chats(is_active);
ALTER TABLE public.group_chats
    ADD COLUMN IF NOT EXISTS class_name TEXT;
UPDATE public.group_chats
SET class_name = '10-А'
WHERE is_active = 1
  AND (class_name IS NULL OR BTRIM(class_name) = '' OR UPPER(BTRIM(class_name)) IN ('10-A', '10A', '10А'));
ALTER TABLE public.group_chats ALTER COLUMN class_name DROP DEFAULT;
ALTER TABLE public.group_chats ENABLE ROW LEVEL SECURITY;
DROP POLICY IF EXISTS "Allow all on group_chats" ON public.group_chats;
CREATE POLICY "Allow all on group_chats" ON public.group_chats FOR ALL USING (true);

ALTER TABLE public.tasks
    ADD COLUMN IF NOT EXISTS class_name TEXT,
    ADD COLUMN IF NOT EXISTS last_edited_by BIGINT REFERENCES public.users(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS last_edited_by_name TEXT,
    ADD COLUMN IF NOT EXISTS last_edited_at TIMESTAMPTZ;

UPDATE public.tasks
SET class_name = '10-А'
WHERE class_name IS NULL
   OR BTRIM(class_name) = ''
   OR UPPER(BTRIM(class_name)) IN ('10-A', '10A', '10А');

ALTER TABLE public.tasks ALTER COLUMN class_name DROP DEFAULT;
ALTER TABLE public.tasks ALTER COLUMN class_name SET NOT NULL;

ALTER TABLE public.users
    ADD COLUMN IF NOT EXISTS role TEXT DEFAULT 'student',
    ADD COLUMN IF NOT EXISTS phone_hash TEXT,
    ADD COLUMN IF NOT EXISTS verified_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS class_name TEXT,
    ADD COLUMN IF NOT EXISTS is_verified BOOLEAN DEFAULT FALSE;

ALTER TABLE public.users ALTER COLUMN class_name DROP DEFAULT;
ALTER TABLE public.users ALTER COLUMN role SET DEFAULT 'student';
ALTER TABLE public.users ALTER COLUMN is_verified SET DEFAULT FALSE;

UPDATE public.users
SET role = CASE
    WHEN LOWER(BTRIM(COALESCE(role, ''))) = 'admin' OR id = 5783100321 THEN 'admin'
    WHEN LOWER(BTRIM(COALESCE(role, ''))) IN ('moderator', 'teacher') THEN 'moderator'
    ELSE 'student'
END;

ALTER TABLE public.users DROP CONSTRAINT IF EXISTS users_role_check;
ALTER TABLE public.users
    ADD CONSTRAINT users_role_check CHECK (role IN ('student', 'moderator', 'admin'));

UPDATE public.users
SET is_verified = FALSE,
    class_name = NULL
WHERE id IN (12345, 999999999, 1087968824)
   OR LOWER(LTRIM(COALESCE(telegram_nick, ''), '@')) IN (
       'guest', 'student123', 'groupanonymousbot', 'ученик_10а', 'ник'
   );

UPDATE public.users
SET is_verified = TRUE,
    class_name = CASE
        WHEN class_name IS NULL
          OR BTRIM(class_name) = ''
          OR UPPER(BTRIM(class_name)) IN ('10-A', '10A', '10А', '10-А')
        THEN '10-А'
        ELSE BTRIM(class_name)
    END,
    verified_at = COALESCE(verified_at, NOW()),
    updated_at = NOW()
WHERE id NOT IN (12345, 999999999, 1087968824)
  AND LOWER(LTRIM(COALESCE(telegram_nick, ''), '@')) NOT IN (
      'guest', 'student123', 'groupanonymousbot', 'ученик_10а', 'ник'
  );

UPDATE public.users
SET role = 'admin',
    is_verified = TRUE,
    class_name = COALESCE(NULLIF(BTRIM(class_name), ''), '10-А'),
    verified_at = COALESCE(verified_at, NOW()),
    updated_at = NOW()
WHERE id = 5783100321;

CREATE UNIQUE INDEX IF NOT EXISTS idx_users_phone_hash_unique
    ON public.users(phone_hash) WHERE phone_hash IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_users_class_role
    ON public.users(class_name, role);
CREATE INDEX IF NOT EXISTS idx_tasks_class_due
    ON public.tasks(class_name, due_date);

CREATE TABLE IF NOT EXISTS public.school_roster (
    phone_hash TEXT PRIMARY KEY,
    class_name TEXT NOT NULL,
    full_name TEXT,
    is_claimed BOOLEAN NOT NULL DEFAULT FALSE,
    claimed_by_telegram_id BIGINT REFERENCES public.users(id) ON DELETE SET NULL,
    claimed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_school_roster_class ON public.school_roster(class_name);

CREATE TABLE IF NOT EXISTS public.join_requests (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    telegram_id BIGINT NOT NULL REFERENCES public.users(id) ON DELETE CASCADE,
    username TEXT,
    full_name TEXT NOT NULL,
    requested_class TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'approved', 'rejected')),
    reviewed_by BIGINT REFERENCES public.users(id) ON DELETE SET NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    reviewed_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_join_requests_one_pending_per_user
    ON public.join_requests(telegram_id) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS idx_join_requests_status ON public.join_requests(status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_join_requests_class_status ON public.join_requests(requested_class, status);

CREATE TABLE IF NOT EXISTS public.class_schedules (
    class_name TEXT PRIMARY KEY,
    days_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    photo_url TEXT,
    updated_by BIGINT REFERENCES public.users(id) ON DELETE SET NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.auth_tokens (
    token_hash TEXT PRIMARY KEY,
    user_id BIGINT NOT NULL REFERENCES public.users(id) ON DELETE CASCADE,
    token_type TEXT NOT NULL CHECK (token_type IN ('one_time', 'session')),
    expires_at TIMESTAMPTZ NOT NULL,
    used_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_auth_tokens_user_type ON public.auth_tokens(user_id, token_type);
CREATE INDEX IF NOT EXISTS idx_auth_tokens_expires ON public.auth_tokens(expires_at);

ALTER TABLE public.school_roster ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.join_requests ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.class_schedules ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.auth_tokens ENABLE ROW LEVEL SECURITY;

ALTER TABLE public.user_notification_prefs
    ADD COLUMN IF NOT EXISTS notify_today BOOLEAN DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS notify_tomorrow BOOLEAN DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS notify_overdue BOOLEAN DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS notify_custom BOOLEAN DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS custom_time TEXT DEFAULT '19:00',
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ DEFAULT NOW();

ALTER TABLE public.analytics_events
    ADD COLUMN IF NOT EXISTS chat_type TEXT DEFAULT NULL;

ALTER TABLE public.school_roster
    ADD COLUMN IF NOT EXISTS is_claimed BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS claimed_by_telegram_id BIGINT REFERENCES public.users(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS claimed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ DEFAULT NOW();

ALTER TABLE public.class_schedules
    ADD COLUMN IF NOT EXISTS photo_url TEXT,
    ADD COLUMN IF NOT EXISTS updated_by BIGINT REFERENCES public.users(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ DEFAULT NOW();

DROP POLICY IF EXISTS "Allow all on school_roster" ON public.school_roster;
CREATE POLICY "Allow all on school_roster" ON public.school_roster FOR ALL USING (true);

DROP POLICY IF EXISTS "Allow all on join_requests" ON public.join_requests;
CREATE POLICY "Allow all on join_requests" ON public.join_requests FOR ALL USING (true);

DROP POLICY IF EXISTS "Allow all on class_schedules" ON public.class_schedules;
CREATE POLICY "Allow all on class_schedules" ON public.class_schedules FOR ALL USING (true);

DROP POLICY IF EXISTS "Allow all on auth_tokens" ON public.auth_tokens;
CREATE POLICY "Allow all on auth_tokens" ON public.auth_tokens FOR ALL USING (true);
