"""Canonical M0 account roles and their portal boundaries."""

NORMAL_ROLE = "normal"
ADMINISTRATIVE_ROLE = "administrative"
DEVELOPER_ROLE = "developer"
RESEARCHER_ROLE = "researcher"
GENERAL_MANAGER_ROLE = "general_manager"
SUPERVISOR_ROLE = "supervisor"
SUPER_ADMIN_ROLE = "super_admin"

# ``normal`` is retained as the pending, unassigned account state.
USER_ROLES = frozenset({
    NORMAL_ROLE,
    ADMINISTRATIVE_ROLE,
    DEVELOPER_ROLE,
    RESEARCHER_ROLE,
    GENERAL_MANAGER_ROLE,
})
ADMIN_PORTAL_ROLES = frozenset({SUPERVISOR_ROLE, SUPER_ADMIN_ROLE})
FULL_ACCESS_ROLES = ADMIN_PORTAL_ROLES
ALL_ACCOUNT_ROLES = USER_ROLES | ADMIN_PORTAL_ROLES
