CREATE TABLE events (
                        event_id VARCHAR(255) PRIMARY KEY,
                        user_id VARCHAR(255),
                        amount INT,
                        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
