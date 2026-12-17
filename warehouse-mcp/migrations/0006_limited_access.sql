-- Limited access: a 'limited' account or invitation reads only one named limited
-- permission scope (access_scope), a fixed set of reviewed views in
-- marts_scope_<access_scope> that the warehouse's wh_s_<access_scope> role reads
-- (orpheus_engine/defs/warehouse_access/limited_scopes.py). Every other level
-- has no scope. Changing either column bumps access_epoch (auth_store.py).
ALTER TABLE mcp_auth.users DROP CONSTRAINT users_access_level_check;
ALTER TABLE mcp_auth.users
    ADD COLUMN access_scope text,
    ADD CONSTRAINT users_access_level_check
        CHECK (access_level IN ('scoped', 'limited', 'full')),
    ADD CONSTRAINT users_access_scope_check
        CHECK ((access_level = 'limited') = (access_scope IS NOT NULL)
               AND (access_scope IS NULL OR access_scope ~ '^[a-z][a-z0-9_]{2,40}$'));
ALTER TABLE mcp_auth.email_invites DROP CONSTRAINT email_invites_access_level_check;
ALTER TABLE mcp_auth.email_invites
    ADD COLUMN access_scope text,
    ADD CONSTRAINT email_invites_access_level_check
        CHECK (access_level IN ('scoped', 'limited', 'full')),
    ADD CONSTRAINT email_invites_access_scope_check
        CHECK ((access_level = 'limited') = (access_scope IS NOT NULL)
               AND (access_scope IS NULL OR access_scope ~ '^[a-z][a-z0-9_]{2,40}$'));
