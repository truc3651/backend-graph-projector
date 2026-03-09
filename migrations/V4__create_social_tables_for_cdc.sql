-- Migration: Create social relationship tables for CDC
-- These tables enable Change Data Capture for follows, blocks, and friend list entries.
-- Add this migration to backend-users-management project.

-- Follows table: tracks user follow relationships
CREATE SEQUENCE users.q_follows_id INCREMENT BY 10 MINVALUE 1 NO MAXVALUE START WITH 1 CACHE 10 NO CYCLE;
CREATE TABLE users.t_follows (
    id BIGINT DEFAULT nextval('users.q_follows_id') PRIMARY KEY,
    follower_id BIGINT NOT NULL,
    followed_id BIGINT NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_follows_follower FOREIGN KEY (follower_id) REFERENCES users.t_users(id) ON DELETE CASCADE,
    CONSTRAINT fk_follows_followed FOREIGN KEY (followed_id) REFERENCES users.t_users(id) ON DELETE CASCADE,
    CONSTRAINT unique_follow UNIQUE (follower_id, followed_id),
    CONSTRAINT check_no_self_follow CHECK (follower_id <> followed_id)
);

CREATE INDEX t_follows_idx_follower_id ON users.t_follows(follower_id);
CREATE INDEX t_follows_idx_followed_id ON users.t_follows(followed_id);

-- Blocks table: tracks user block relationships
CREATE SEQUENCE users.q_blocks_id INCREMENT BY 10 MINVALUE 1 NO MAXVALUE START WITH 1 CACHE 10 NO CYCLE;
CREATE TABLE users.t_blocks (
    id BIGINT DEFAULT nextval('users.q_blocks_id') PRIMARY KEY,
    blocker_id BIGINT NOT NULL,
    blocked_id BIGINT NOT NULL,
    reason VARCHAR(500),
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_blocks_blocker FOREIGN KEY (blocker_id) REFERENCES users.t_users(id) ON DELETE CASCADE,
    CONSTRAINT fk_blocks_blocked FOREIGN KEY (blocked_id) REFERENCES users.t_users(id) ON DELETE CASCADE,
    CONSTRAINT unique_block UNIQUE (blocker_id, blocked_id),
    CONSTRAINT check_no_self_block CHECK (blocker_id <> blocked_id)
);

CREATE INDEX t_blocks_idx_blocker_id ON users.t_blocks(blocker_id);
CREATE INDEX t_blocks_idx_blocked_id ON users.t_blocks(blocked_id);

-- Friend list entries table: categorizes friends into custom lists
CREATE SEQUENCE users.q_friend_list_entries_id INCREMENT BY 10 MINVALUE 1 NO MAXVALUE START WITH 1 CACHE 10 NO CYCLE;
CREATE TABLE users.t_friend_list_entries (
    id BIGINT DEFAULT nextval('users.q_friend_list_entries_id') PRIMARY KEY,
    user_id BIGINT NOT NULL,
    friend_id BIGINT NOT NULL,
    list_name VARCHAR(100) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_friend_list_entries_user FOREIGN KEY (user_id) REFERENCES users.t_users(id) ON DELETE CASCADE,
    CONSTRAINT fk_friend_list_entries_friend FOREIGN KEY (friend_id) REFERENCES users.t_users(id) ON DELETE CASCADE,
    CONSTRAINT unique_friend_list_entry UNIQUE (user_id, friend_id, list_name)
);

CREATE INDEX t_friend_list_entries_idx_user_id ON users.t_friend_list_entries(user_id);
CREATE INDEX t_friend_list_entries_idx_friend_id ON users.t_friend_list_entries(friend_id);
CREATE INDEX t_friend_list_entries_idx_list_name ON users.t_friend_list_entries(user_id, list_name);

-- Enable logical replication for CDC (run as superuser if not already enabled)
-- ALTER SYSTEM SET wal_level = logical;
-- SELECT pg_reload_conf();
