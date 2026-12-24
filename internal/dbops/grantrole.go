package dbops

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/hashicorp/terraform-plugin-log/tflog"
	"github.com/pingcap/errors"

	"github.com/ClickHouse/terraform-provider-clickhousedbops/internal/clickhouseclient"
	"github.com/ClickHouse/terraform-provider-clickhousedbops/internal/querybuilder"
)

type GrantRole struct {
	RoleName        string  `json:"granted_role_name"`
	GranteeUserName *string `json:"user_name"`
	GranteeRoleName *string `json:"role_name"`
	AdminOption     bool    `json:"with_admin_option"`
}

// defaultRoles mirrors the default role settings of a user as stored in system.users.
type defaultRoles struct {
	// all is true when the user has DEFAULT ROLE ALL (or ALL EXCEPT ...). In that case ClickHouse leaves
	// default_roles_list empty and every granted role is active, including the ones granted later on.
	all bool
	// roles is the explicit list of default roles. Only meaningful when all is false.
	roles []string
}

func (i *impl) GrantRole(ctx context.Context, grantRole GrantRole, clusterName *string) (*GrantRole, error) {
	var to string
	{
		if grantRole.GranteeUserName != nil {
			to = *grantRole.GranteeUserName
		} else if grantRole.GranteeRoleName != nil {
			to = *grantRole.GranteeRoleName
		} else {
			return nil, errors.New("either GranteeUserName or GranteeRoleName must be set")
		}
	}

	if grantRole.GranteeUserName != nil {
		defer i.lockUserRoles(*grantRole.GranteeUserName)()
	}

	sql, err := querybuilder.GrantRole(grantRole.RoleName, to).WithCluster(clusterName).WithAdminOption(grantRole.AdminOption).Build()
	if err != nil {
		return nil, errors.WithMessage(err, "error building query")
	}

	err = i.clickhouseClient.Exec(ctx, sql)
	if err != nil {
		return nil, errors.WithMessage(err, "error running query")
	}

	// Activate role as DEFAULT ROLE if grantee is a user (not a role)
	if grantRole.GranteeUserName != nil {
		// Try to activate as default role, but don't fail if it doesn't work
		// The role is still granted successfully even if activation fails
		if err := i.activateDefaultRole(ctx, *grantRole.GranteeUserName, grantRole.RoleName, clusterName); err != nil {
			tflog.Warn(ctx, "Role was granted but could not be activated as default role", map[string]interface{}{
				"user":  *grantRole.GranteeUserName,
				"role":  grantRole.RoleName,
				"error": err.Error(),
			})
		}
	}

	return i.GetGrantRole(ctx, grantRole.RoleName, grantRole.GranteeUserName, grantRole.GranteeRoleName, clusterName)
}

func (i *impl) GetGrantRole(ctx context.Context, grantedRoleName string, granteeUserName *string, granteeRoleName *string, clusterName *string) (*GrantRole, error) {
	var granteeWhere querybuilder.Where
	{
		if granteeUserName != nil {
			granteeWhere = querybuilder.WhereEquals("user_name", *granteeUserName)
		} else if granteeRoleName != nil {
			granteeWhere = querybuilder.WhereEquals("role_name", *granteeRoleName)
		} else {
			return nil, errors.New("either GranteeUserName or GranteeRoleName must be set")
		}
	}

	sql, err := querybuilder.NewSelect(
		[]querybuilder.Field{
			querybuilder.NewField("granted_role_name"),
			querybuilder.NewField("user_name"),
			querybuilder.NewField("role_name"),
			querybuilder.NewField("with_admin_option"),
		},
		"system.role_grants").
		WithCluster(clusterName).
		Where(querybuilder.WhereEquals("granted_role_name", grantedRoleName), granteeWhere).
		Build()
	if err != nil {
		return nil, errors.WithMessage(err, "error building query")
	}

	var grantRole *GrantRole

	err = i.clickhouseClient.Select(ctx, sql, func(data clickhouseclient.Row) error {
		roleName, err := data.GetString("granted_role_name")
		if err != nil {
			return errors.WithMessage(err, "error scanning query result, missing 'name' field")
		}
		granteeUserName, err := data.GetNullableString("user_name")
		if err != nil {
			return errors.WithMessage(err, "error scanning query result, missing 'user_name' field")
		}
		granteeRoleName, err := data.GetNullableString("role_name")
		if err != nil {
			return errors.WithMessage(err, "error scanning query result, missing 'role_name' field")
		}
		adminOption, err := data.GetBool("with_admin_option")
		if err != nil {
			return errors.WithMessage(err, "error scanning query result, missing 'with_admin_option' field")
		}
		grantRole = &GrantRole{
			RoleName:        roleName,
			GranteeUserName: granteeUserName,
			GranteeRoleName: granteeRoleName,
			AdminOption:     adminOption,
		}
		return nil
	})
	if err != nil {
		return nil, errors.WithMessage(err, "error running query")
	}

	if grantRole == nil {
		// Grant not found
		return nil, nil
	}

	return grantRole, nil
}

func (i *impl) RevokeGrantRole(ctx context.Context, grantedRoleName string, granteeUserName *string, granteeRoleName *string, clusterName *string) error {
	var grantee string
	{
		if granteeUserName != nil {
			grantee = *granteeUserName
		} else if granteeRoleName != nil {
			grantee = *granteeRoleName
		} else {
			return errors.New("either GranteeUserName or GranteeRoleName must be set")
		}
	}

	if granteeUserName != nil {
		defer i.lockUserRoles(*granteeUserName)()
	}

	sql, err := querybuilder.RevokeRole(grantedRoleName, grantee).WithCluster(clusterName).Build()
	if err != nil {
		return errors.WithMessage(err, "error building query")
	}

	err = i.clickhouseClient.Exec(ctx, sql)
	if err != nil {
		return errors.WithMessage(err, "error running query")
	}

	// Deactivate role from DEFAULT ROLE if grantee is a user (not a role)
	if granteeUserName != nil {
		// Try to deactivate from default role, but don't fail if it doesn't work
		// The role is still revoked successfully even if deactivation fails
		if err := i.deactivateDefaultRole(ctx, *granteeUserName, grantedRoleName, clusterName); err != nil {
			tflog.Warn(ctx, "Role was revoked but could not be removed from default roles", map[string]interface{}{
				"user":  *granteeUserName,
				"role":  grantedRoleName,
				"error": err.Error(),
			})
		}
	}

	return nil
}

// lockUserRoles serializes role changes for a single user and returns the function releasing the lock.
// ALTER USER ... DEFAULT ROLE replaces the whole list, so it is a read-modify-write operation: terraform creates
// grants in parallel, and without the lock two grants to the same user would overwrite each other's default roles.
func (i *impl) lockUserRoles(userName string) func() {
	value, _ := i.userRolesLocks.LoadOrStore(userName, &sync.Mutex{})
	mu := value.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

// activateDefaultRole adds the role to user's default roles using ALTER USER DEFAULT ROLE.
// It does nothing for users having DEFAULT ROLE ALL: the new role is already active for them, and setting an
// explicit list would deactivate all of their other roles.
func (i *impl) activateDefaultRole(ctx context.Context, userName string, roleName string, clusterName *string) error {
	// Get current default roles
	current, err := i.getDefaultRoles(ctx, userName, clusterName)
	if err != nil {
		// Without knowing the current default roles we can't safely change them.
		return errors.WithMessage(err, "error getting current default roles")
	}

	if current.all || slices.Contains(current.roles, roleName) {
		return nil
	}

	// Add the new role to the list
	newRoles := append(current.roles, roleName)

	// Build ALTER USER DEFAULT ROLE query
	sql := buildAlterUserDefaultRoleSQL(userName, newRoles, clusterName)

	// Execute the query
	if err := i.clickhouseClient.Exec(ctx, sql); err != nil {
		// If ALTER USER fails, return error but don't fail the entire grant operation
		// The role is still granted, just not activated as default
		return errors.WithMessage(err, "error executing ALTER USER DEFAULT ROLE")
	}

	return nil
}

// deactivateDefaultRole removes the role from user's default roles using ALTER USER DEFAULT ROLE
func (i *impl) deactivateDefaultRole(ctx context.Context, userName string, roleName string, clusterName *string) error {
	// Get current default roles
	current, err := i.getDefaultRoles(ctx, userName, clusterName)
	if err != nil {
		// Without knowing the current default roles we can't safely change them.
		return errors.WithMessage(err, "error getting current default roles")
	}

	// If role is not explicitly listed in default roles, nothing to do
	if current.all || !slices.Contains(current.roles, roleName) {
		return nil
	}

	newRoles := slices.DeleteFunc(current.roles, func(role string) bool { return role == roleName })

	// Build ALTER USER DEFAULT ROLE query with updated list
	sql := buildAlterUserDefaultRoleSQL(userName, newRoles, clusterName)

	// Execute the query
	if err := i.clickhouseClient.Exec(ctx, sql); err != nil {
		// If ALTER USER fails, return error but don't fail the entire revoke operation
		// The role is still revoked, just not deactivated from default
		return errors.WithMessage(err, "error executing ALTER USER DEFAULT ROLE")
	}

	return nil
}

// getDefaultRoles retrieves current default roles for a user from system.users
func (i *impl) getDefaultRoles(ctx context.Context, userName string, clusterName *string) (*defaultRoles, error) {
	// Use toString() to convert Array(String) to string representation
	sql, err := querybuilder.
		NewSelect(
			[]querybuilder.Field{
				querybuilder.NewField("default_roles_all"),
				querybuilder.NewField("default_roles_list").ToString(),
			},
			"system.users",
		).
		WithCluster(clusterName).
		Where(querybuilder.WhereEquals("name", userName)).
		Build()
	if err != nil {
		return nil, errors.WithMessage(err, "error building SELECT query")
	}

	// With a cluster name there is one row per shard.
	result := defaultRoles{}
	found := false
	err = i.clickhouseClient.Select(ctx, sql, func(data clickhouseclient.Row) error {
		found = true

		all, err := data.GetBool("default_roles_all")
		if err != nil {
			return errors.WithMessage(err, "error scanning default_roles_all field")
		}
		if all {
			result.all = true
			return nil
		}

		// default_roles_list is an Array(String) in ClickHouse, converted to string via toString()
		// toString() always returns a string, even for empty arrays (returns "[]")
		rolesValue, err := data.GetString("default_roles_list")
		if err != nil {
			// Try nullable string as fallback
			rolesValuePtr, err2 := data.GetNullableString("default_roles_list")
			if err2 != nil {
				return errors.WithMessage(err, "error scanning default_roles_list field")
			}
			if rolesValuePtr == nil || *rolesValuePtr == "" {
				return nil // No default roles
			}
			rolesValue = *rolesValuePtr
		}

		if rolesValue == "" || rolesValue == "[]" {
			return nil // No default roles
		}

		// Parse the array string format from ClickHouse toString()
		// ClickHouse toString() returns arrays as ['role1','role2'] or [] for empty
		rolesStr := strings.Trim(rolesValue, "[]")
		if rolesStr == "" {
			return nil
		}

		// Split by comma and clean up quotes
		parts := strings.Split(rolesStr, ",")
		for _, part := range parts {
			role := strings.Trim(strings.TrimSpace(part), "'\"")
			if role != "" && !slices.Contains(result.roles, role) {
				result.roles = append(result.roles, role)
			}
		}
		return nil
	})
	if err != nil {
		return nil, errors.WithMessage(err, "error running SELECT query")
	}

	if !found {
		// Don't report "no default roles" here, or the caller would overwrite the real ones.
		return nil, errors.Errorf("user %q was not found in system.users", userName)
	}

	return &result, nil
}

// buildAlterUserDefaultRoleSQL builds ALTER USER ... DEFAULT ROLE SQL query
func buildAlterUserDefaultRoleSQL(userName string, roles []string, clusterName *string) string {
	var roleClause string
	if len(roles) == 0 {
		// If no roles, use NONE to remove all default roles
		roleClause = "NONE"
	} else {
		// Quote role names
		quotedRoles := make([]string, 0, len(roles))
		for _, role := range roles {
			quotedRoles = append(quotedRoles, fmt.Sprintf("`%s`", role))
		}
		roleClause = strings.Join(quotedRoles, ", ")
	}

	sql := fmt.Sprintf(
		"ALTER USER `%s` DEFAULT ROLE %s",
		userName,
		roleClause,
	)

	if clusterName != nil {
		sql += fmt.Sprintf(" ON CLUSTER %s", *clusterName)
	}

	return sql + ";"
}
