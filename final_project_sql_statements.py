class SqlQueries:

    songplay_table_insert = ("""
        INSERT INTO songplays (
            songplay_id,
            start_time,
            userid,
            level,
            song_id,
            artist_id,
            sessionid,
            location,
            useragent
        )
        SELECT
            md5(
                coalesce(events.sessionid, '') ||
                coalesce(events.start_time::varchar, '')
            ) AS songplay_id,
            events.start_time,
            events.userid,
            events.level,
            songs.song_id,
            songs.artist_id,
            events.sessionid,
            events.location,
            events.useragent
        FROM (
            SELECT
                TIMESTAMP 'epoch' + ts / 1000 * INTERVAL '1 second' AS start_time,
                *
            FROM staging_events
            WHERE page = 'NextSong'
              AND userid IS NOT NULL
        ) events
        LEFT JOIN staging_songs songs
            ON events.song = songs.title
           AND events.artist = songs.artist_name
           AND events.length = songs.duration;
    """)

    user_table_insert = ("""
        INSERT INTO users (
            userid,
            firstname,
            lastname,
            gender,
            level
        )
        SELECT DISTINCT
            userid,
            firstname,
            lastname,
            gender,
            level
        FROM staging_events
        WHERE page = 'NextSong'
          AND userid IS NOT NULL;
    """)

    song_table_insert = ("""
        INSERT INTO songs (
            song_id,
            title,
            artist_id,
            year,
            duration
        )
        SELECT DISTINCT
            song_id,
            title,
            artist_id,
            year,
            duration
        FROM staging_songs
        WHERE song_id IS NOT NULL;
    """)

    artist_table_insert = ("""
        INSERT INTO artists (
            artist_id,
            name,
            location,
            latitude,
            longitude
        )
        SELECT DISTINCT
            artist_id,
            artist_name,
            artist_location,
            artist_latitude,
            artist_longitude
        FROM staging_songs
        WHERE artist_id IS NOT NULL;
    """)

    time_table_insert = ("""
        INSERT INTO time (
            start_time,
            hour,
            day,
            week,
            month,
            year,
            weekday
        )
        SELECT DISTINCT
            start_time,
            EXTRACT(hour FROM start_time)      AS hour,
            EXTRACT(day FROM start_time)       AS day,
            EXTRACT(week FROM start_time)      AS week,
            EXTRACT(month FROM start_time)     AS month,
            EXTRACT(year FROM start_time)      AS year,
            EXTRACT(dayofweek FROM start_time) AS weekday
        FROM (
            SELECT
                TIMESTAMP 'epoch' + ts / 1000 * INTERVAL '1 second' AS start_time
            FROM staging_events
            WHERE page = 'NextSong'
              AND ts IS NOT NULL
        ) t;
    """)
