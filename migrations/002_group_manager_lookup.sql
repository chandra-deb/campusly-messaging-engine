CREATE INDEX members_group_manager_lookup
 ON members (app, conversation, principal)
 WHERE role = 'manager';
