def create_tables(conn):
    with conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS predictions")
        cur.execute("CREATE TABLE predictions (session BIGINT, rank INT, aid BIGINT, score DOUBLE PRECISION, received_at TIMESTAMPTZ DEFAULT now())")
        
        cur.execute("DROP TABLE IF EXISTS summaries")
        cur.execute("CREATE TABLE summaries (window_start TIMESTAMPTZ, window_end TIMESTAMPTZ, rank INT, aid BIGINT, count BIGINT)")
        
        cur.execute("DROP TABLE IF EXISTS alerts")
        cur.execute("CREATE TABLE alerts (aid BIGINT, alert_ts TIMESTAMPTZ, count BIGINT, received_at TIMESTAMPTZ DEFAULT now())")
    
    conn.commit()


def insert(cur, topic, data):
    if topic == "predictions":
        # One row per recommended product
        for rank, product in enumerate(data["recommendations"], start=1):
            cur.execute("INSERT INTO predictions (session, rank, aid, score) VALUES (%s, %s, %s, %s)", (data["session"], rank, product["aid"], product["score"]))
    elif topic == "summaries":
        for rank, product in enumerate(data["products"], start=1):
            cur.execute("INSERT INTO summaries VALUES (%s, %s, %s, %s, %s)", (data["window_start"], data["window_end"], rank, product["aid"], product["count"]))
    elif topic == "alerts":
        cur.execute("INSERT INTO alerts (aid, alert_ts, count) VALUES (%s, %s, %s)", (data["aid"], data["timestamp"], data["count"]))