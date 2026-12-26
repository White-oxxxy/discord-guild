BEGIN;

CREATE ROLE guild_review_executor NOLOGIN;
CREATE ROLE guild_review_auditor NOLOGIN;

REVOKE ALL ON TABLE public.inbox_barrier_resolutions FROM PUBLIC;
REVOKE ALL ON TABLE public.inbox_review_quarantine FROM PUBLIC;

GRANT USAGE ON SCHEMA public TO guild_review_executor, guild_review_auditor;

GRANT SELECT ON TABLE public.inbox_barrier_resolutions
    TO guild_review_auditor;

GRANT SELECT, INSERT ON TABLE public.inbox_barrier_resolutions
    TO guild_review_executor;

GRANT SELECT ON TABLE
    public.inbox_review_quarantine,
    public.inbox_messages,
    public.inbox_deliveries,
    public.directory_observations,
    public.aggregate_streams,
    public.domain_events
    TO guild_review_executor;

GRANT SELECT, DELETE ON TABLE public.inbox_processing_barriers
    TO guild_review_executor;

GRANT SELECT, UPDATE ON TABLE public.directory_progress
    TO guild_review_executor;

COMMIT;
