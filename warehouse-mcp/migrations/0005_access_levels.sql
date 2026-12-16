-- Access levels: 'scoped' callers read only the Orchard and Airtable schemas they
-- can open (scoped.py); 'full' callers read the whole warehouse. New accounts and
-- invitations are scoped. access_epoch goes up on every level change, so query
-- results cached under the old level stop matching.
ALTER TABLE mcp_auth.users
    ADD COLUMN access_level text NOT NULL DEFAULT 'scoped'
        CHECK (access_level IN ('scoped', 'full')),
    ADD COLUMN access_epoch integer NOT NULL DEFAULT 1;
-- Everyone approved before access levels existed keeps full access.
UPDATE mcp_auth.users SET access_level = 'full' WHERE approved;
ALTER TABLE mcp_auth.email_invites
    ADD COLUMN access_level text NOT NULL DEFAULT 'scoped'
        CHECK (access_level IN ('scoped', 'full'));
