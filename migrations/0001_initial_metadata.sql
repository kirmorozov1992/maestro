-- Initial durable state schema for one Maestro control plane.
--
-- Timestamp values preserve the full u64 range as 20-digit, zero-padded
-- decimal TEXT. BINARY lexical ordering is equal to unsigned numeric ordering.
-- The application must encode/decode this representation consistently.
-- Every SQLx SQLite connection must enable foreign-key enforcement.

CREATE TABLE jobs (
    id TEXT PRIMARY KEY NOT NULL CHECK (length(id) = 36),
    spec_version INTEGER NOT NULL CHECK (spec_version > 0),
    spec_json TEXT NOT NULL CHECK (json_valid(spec_json)),
    status TEXT NOT NULL CHECK (
        status IN (
            'pending',
            'assigned',
            'running',
            'succeeded',
            'failed',
            'stopped',
            'lost'
        )
    ),
    submitted_at_ms TEXT COLLATE BINARY NOT NULL CHECK (
        length(submitted_at_ms) = 20
        AND submitted_at_ms NOT GLOB '*[^0-9]*'
        AND submitted_at_ms <= '18446744073709551615'
    ),
    updated_at_ms TEXT COLLATE BINARY NOT NULL CHECK (
        length(updated_at_ms) = 20
        AND updated_at_ms NOT GLOB '*[^0-9]*'
        AND updated_at_ms <= '18446744073709551615'
    ),
    started_at_ms TEXT COLLATE BINARY CHECK (
        started_at_ms IS NULL OR (
            length(started_at_ms) = 20
            AND started_at_ms NOT GLOB '*[^0-9]*'
            AND started_at_ms <= '18446744073709551615'
        )
    ),
    finished_at_ms TEXT COLLATE BINARY CHECK (
        finished_at_ms IS NULL OR (
            length(finished_at_ms) = 20
            AND finished_at_ms NOT GLOB '*[^0-9]*'
            AND finished_at_ms <= '18446744073709551615'
        )
    ),
    terminal_result_json TEXT CHECK (
        terminal_result_json IS NULL OR json_valid(terminal_result_json)
    ),
    terminal_allocation_id TEXT,
    terminal_agent_id TEXT,
    CHECK (updated_at_ms >= submitted_at_ms),
    CHECK (started_at_ms IS NULL OR started_at_ms >= submitted_at_ms),
    CHECK (finished_at_ms IS NULL OR finished_at_ms >= COALESCE(started_at_ms, submitted_at_ms)),
    CHECK (started_at_ms IS NULL OR updated_at_ms >= started_at_ms),
    CHECK (
        (
            status IN ('pending', 'assigned', 'running')
            AND finished_at_ms IS NULL
            AND terminal_result_json IS NULL
        )
        OR (
            status IN ('succeeded', 'failed', 'stopped', 'lost')
            AND finished_at_ms IS NOT NULL
            AND terminal_result_json IS NOT NULL
        )
    ),
    CHECK (status NOT IN ('pending', 'assigned') OR started_at_ms IS NULL),
    CHECK (status <> 'running' OR started_at_ms IS NOT NULL),
    CHECK (
        (terminal_allocation_id IS NULL AND terminal_agent_id IS NULL)
        OR (terminal_allocation_id IS NOT NULL AND terminal_agent_id IS NOT NULL)
    ),
    FOREIGN KEY (terminal_allocation_id, terminal_agent_id)
        REFERENCES allocations (id, agent_id)
        DEFERRABLE INITIALLY DEFERRED
);

CREATE TABLE agents (
    id TEXT PRIMARY KEY NOT NULL CHECK (length(id) = 36),
    address TEXT NOT NULL CHECK (length(trim(address)) > 0),
    last_heartbeat_at_ms TEXT COLLATE BINARY NOT NULL CHECK (
        length(last_heartbeat_at_ms) = 20
        AND last_heartbeat_at_ms NOT GLOB '*[^0-9]*'
        AND last_heartbeat_at_ms <= '18446744073709551615'
    ),
    health TEXT NOT NULL CHECK (health IN ('healthy', 'unhealthy')),
    availability TEXT NOT NULL CHECK (availability IN ('idle', 'busy')),
    reservation_allocation_id TEXT UNIQUE,
    recovery_deadline_ms TEXT COLLATE BINARY CHECK (
        recovery_deadline_ms IS NULL OR (
            length(recovery_deadline_ms) = 20
            AND recovery_deadline_ms NOT GLOB '*[^0-9]*'
            AND recovery_deadline_ms <= '18446744073709551615'
        )
    ),
    CHECK (
        (availability = 'idle' AND reservation_allocation_id IS NULL)
        OR (availability = 'busy' AND reservation_allocation_id IS NOT NULL)
    ),
    FOREIGN KEY (reservation_allocation_id, id)
        REFERENCES allocations (id, agent_id)
        DEFERRABLE INITIALLY DEFERRED
);

CREATE TABLE allocations (
    id TEXT PRIMARY KEY NOT NULL CHECK (length(id) = 36),
    job_id TEXT NOT NULL REFERENCES jobs (id) ON DELETE RESTRICT,
    agent_id TEXT NOT NULL REFERENCES agents (id) ON DELETE RESTRICT,
    status TEXT NOT NULL CHECK (
        status IN ('assigned', 'running', 'succeeded', 'failed', 'stopped', 'lost')
    ),
    attempt INTEGER NOT NULL CHECK (attempt BETWEEN 1 AND 4294967295),
    assigned_at_ms TEXT COLLATE BINARY NOT NULL CHECK (
        length(assigned_at_ms) = 20
        AND assigned_at_ms NOT GLOB '*[^0-9]*'
        AND assigned_at_ms <= '18446744073709551615'
    ),
    started_at_ms TEXT COLLATE BINARY CHECK (
        started_at_ms IS NULL OR (
            length(started_at_ms) = 20
            AND started_at_ms NOT GLOB '*[^0-9]*'
            AND started_at_ms <= '18446744073709551615'
        )
    ),
    finished_at_ms TEXT COLLATE BINARY CHECK (
        finished_at_ms IS NULL OR (
            length(finished_at_ms) = 20
            AND finished_at_ms NOT GLOB '*[^0-9]*'
            AND finished_at_ms <= '18446744073709551615'
        )
    ),
    CHECK (started_at_ms IS NULL OR started_at_ms >= assigned_at_ms),
    CHECK (finished_at_ms IS NULL OR finished_at_ms >= assigned_at_ms),
    CHECK (
        finished_at_ms IS NULL
        OR started_at_ms IS NULL
        OR finished_at_ms >= started_at_ms
    ),
    CHECK ((status IN ('assigned', 'running') AND finished_at_ms IS NULL)
        OR (status IN ('succeeded', 'failed', 'stopped', 'lost') AND finished_at_ms IS NOT NULL)),
    CHECK (status <> 'running' OR started_at_ms IS NOT NULL),
    UNIQUE (job_id, attempt),
    UNIQUE (id, agent_id)
);

CREATE INDEX idx_jobs_submitted_at_id
    ON jobs (submitted_at_ms, id);

CREATE INDEX idx_jobs_status
    ON jobs (status);

CREATE INDEX idx_agents_placement
    ON agents (health, availability, id);

CREATE INDEX idx_allocations_agent_status
    ON allocations (agent_id, status);

CREATE UNIQUE INDEX uq_allocations_active_per_job
    ON allocations (job_id)
    WHERE status IN ('assigned', 'running');

CREATE UNIQUE INDEX uq_allocations_active_per_agent
    ON allocations (agent_id)
    WHERE status IN ('assigned', 'running');

CREATE TABLE pending_queue (
    queue_seq INTEGER PRIMARY KEY AUTOINCREMENT CHECK (queue_seq > 0),
    job_id TEXT NOT NULL UNIQUE REFERENCES jobs (id) ON DELETE CASCADE
);

CREATE TABLE assignment_queue (
    delivery_seq INTEGER PRIMARY KEY AUTOINCREMENT CHECK (delivery_seq > 0),
    agent_id TEXT NOT NULL UNIQUE REFERENCES agents (id) ON DELETE CASCADE,
    allocation_id TEXT NOT NULL UNIQUE,
    FOREIGN KEY (allocation_id, agent_id)
        REFERENCES allocations (id, agent_id)
        ON DELETE CASCADE
        DEFERRABLE INITIALLY DEFERRED
);

CREATE TABLE stop_requests (
    allocation_id TEXT PRIMARY KEY NOT NULL
        REFERENCES allocations (id) ON DELETE CASCADE
);
