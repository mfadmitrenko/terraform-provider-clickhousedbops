package dbops

import (
	"context"

	"github.com/google/uuid"
	"github.com/pingcap/errors"

	"github.com/ClickHouse/terraform-provider-clickhousedbops/internal/clickhouseclient"
	"github.com/ClickHouse/terraform-provider-clickhousedbops/internal/querybuilder"
)

type User struct {
	ID                 string   `json:"id"`
	Name               string   `json:"name"`
	PasswordSha256Hash string   `json:"-"`
	DefaultRole        string   `json:"-"`
	SSLCertificateCN   string   `json:"-"`
	SettingsProfile    string   `json:"-"`
	SettingsProfiles   []string `json:"-"`
	// AlreadyExisted is set by CreateUser when the user was already there and has been updated instead.
	AlreadyExisted bool `json:"-"`
}

func (i *impl) resolveUserName(ctx context.Context, ref string, clusterName *string) (string, error) {
	if _, err := uuid.Parse(ref); err == nil {
		u, err := i.GetUserByUUID(ctx, ref, clusterName)
		if err != nil {
			return "", err
		}
		if u == nil {
			return "", nil
		}
		return u.Name, nil
	}
	// Not a UUID → treat as username directly
	return ref, nil
}

func (u *User) HasSettingProfile(profileName string) bool {
	for _, p := range u.SettingsProfiles {
		if p == profileName {
			return true
		}
	}

	return false
}

// CreateUser creates the user. If a user with the same name already exists, it is updated to match the requested
// authentication method, default role and settings profile, and AlreadyExisted is set in the returned value.
func (i *impl) CreateUser(ctx context.Context, user User, clusterName *string) (*User, error) {
	existing, err := i.GetUserByName(ctx, user.Name, clusterName)
	if err != nil {
		return nil, errors.WithMessage(err, "error checking if user already exists")
	}

	q := querybuilder.
		NewCreateUser(user.Name).
		WithCluster(clusterName)

	// Choose identification method
	if user.SSLCertificateCN != "" {
		q = q.IdentifiedWithSSLCertCN(user.SSLCertificateCN)
	} else if user.PasswordSha256Hash != "" {
		q = q.Identified(querybuilder.IdentificationSHA256Hash, user.PasswordSha256Hash)
	}

	if user.DefaultRole != "" {
		q = q.WithDefaultRole(&user.DefaultRole)
	}

	if user.SettingsProfile != "" {
		q = q.WithSettingsProfile(&user.SettingsProfile)
	}

	sql, err := q.Build()
	if err != nil {
		return nil, errors.WithMessage(err, "error building query")
	}

	err = i.clickhouseClient.Exec(ctx, sql)
	if err != nil {
		return nil, errors.WithMessage(err, "error running query")
	}

	if existing != nil {
		return i.adoptUser(ctx, user, clusterName)
	}

	created, err := i.GetUserByName(ctx, user.Name, clusterName)
	if err != nil {
		return nil, err
	}
	if created == nil {
		return nil, errors.Errorf("user %q was created but was not found in system.users", user.Name)
	}

	return created, nil
}

// adoptUser applies the requested configuration to an existing user, which CREATE USER IF NOT EXISTS leaves untouched.
func (i *impl) adoptUser(ctx context.Context, user User, clusterName *string) (*User, error) {
	user.ID = user.Name
	updated, err := i.UpdateUser(ctx, user, clusterName)
	if err != nil {
		return nil, errors.WithMessage(err, "error updating existing user")
	}

	if user.DefaultRole != "" {
		_, err = i.GrantRole(ctx, GrantRole{RoleName: user.DefaultRole, GranteeUserName: &user.Name}, clusterName)
		if err != nil {
			return nil, errors.WithMessage(err, "error granting default role to existing user")
		}
	}

	updated.AlreadyExisted = true
	return updated, nil
}

func (i *impl) GetUserByName(ctx context.Context, name string, clusterName *string) (*User, error) {
	sql, err := querybuilder.
		NewSelect([]querybuilder.Field{
			querybuilder.NewField("name"),
			querybuilder.NewField("id").ToString(), // optional; for introspection only
		}, "system.users").
		WithCluster(clusterName).
		Where(querybuilder.WhereEquals("name", name)).
		Build()
	if err != nil {
		return nil, errors.WithMessage(err, "error building query")
	}

	var user *User
	err = i.clickhouseClient.Select(ctx, sql, func(data clickhouseclient.Row) error {
		n, err := data.GetString("name")
		if err != nil {
			return errors.WithMessage(err, "error scanning query result, missing 'name' field")
		}
		chID, _ := data.GetNullableString("id") // may vary across nodes; do not use for identity
		u := &User{Name: n}
		if chID != nil {
			u.ID = *chID
		}
		user = u
		return nil
	})
	if err != nil {
		return nil, errors.WithMessage(err, "error running query")
	}
	if user == nil {
		return nil, nil // not found
	}

	// Also fetch settings profiles (unchanged)
	{
		sql, err = querybuilder.
			NewSelect([]querybuilder.Field{querybuilder.NewField("inherit_profile")}, "system.settings_profile_elements").
			WithCluster(clusterName).
			Where(querybuilder.WhereEquals("user_name", user.Name)).
			Build()
		if err != nil {
			return nil, errors.WithMessage(err, "error building query")
		}

		profiles := make([]string, 0)
		err = i.clickhouseClient.Select(ctx, sql, func(data clickhouseclient.Row) error {
			profile, err := data.GetNullableString("inherit_profile")
			if err != nil {
				return errors.WithMessage(err, "error scanning query result, missing 'inherit_profile' field")
			}
			if profile != nil {
				profiles = append(profiles, *profile)
			}
			return nil
		})
		if err != nil {
			return nil, errors.WithMessage(err, "error running query")
		}
		user.SettingsProfiles = profiles
		if len(profiles) > 0 {
			user.SettingsProfile = profiles[0]
		}
	}

	return user, nil
}

func (i *impl) GetUserByUUID(ctx context.Context, uuidStr string, clusterName *string) (*User, error) {
	if _, parseErr := uuid.Parse(uuidStr); parseErr != nil {
		return i.GetUserByName(ctx, uuidStr, clusterName)
	}

	sql, err := querybuilder.
		NewSelect([]querybuilder.Field{querybuilder.NewField("name")}, "system.users").
		WithCluster(clusterName).
		Where(querybuilder.WhereEquals("id", uuidStr)).
		Build()
	if err != nil {
		return nil, errors.WithMessage(err, "error building query")
	}
	var name string
	err = i.clickhouseClient.Select(ctx, sql, func(data clickhouseclient.Row) error {
		n, err := data.GetString("name")
		if err != nil {
			return errors.WithMessage(err, "error scanning query result, missing 'name' field")
		}
		name = n
		return nil
	})
	if err != nil {
		return nil, errors.WithMessage(err, "error running query")
	}
	if name == "" {
		return nil, nil
	}
	return i.GetUserByName(ctx, name, clusterName)
}

// Delete by name
func (i *impl) DeleteUser(ctx context.Context, name string, clusterName *string) error {
	user, err := i.GetUserByName(ctx, name, clusterName)
	if err != nil {
		return errors.WithMessage(err, "error getting user")
	}
	if user == nil {
		return nil // desired state
	}

	sql, err := querybuilder.NewDropUser(user.Name).WithCluster(clusterName).Build()
	if err != nil {
		return errors.WithMessage(err, "error building query")
	}
	if err = i.clickhouseClient.Exec(ctx, sql); err != nil {
		return errors.WithMessage(err, "error running query")
	}
	return nil
}

func (i *impl) FindUserByName(ctx context.Context, name string, clusterName *string) (*User, error) {
	return i.GetUserByName(ctx, name, clusterName)
}

// UpdateUser updates name, settings profile and authentication method of the user identified by user.ID.
// The current authentication method can't be compared, so SSLCertificateCN or PasswordSha256Hash must only be set when
// it has to be changed. DefaultRole is ignored: use GrantRole and RevokeGrantRole.
func (i *impl) UpdateUser(ctx context.Context, user User, clusterName *string) (*User, error) {
	currentName := user.ID
	existing, err := i.GetUserByName(ctx, currentName, clusterName)
	if err != nil {
		return nil, errors.WithMessage(err, "Unable to get existing user")
	}
	if existing == nil {
		return nil, errors.Errorf("user %q not found", currentName)
	}

	// Only rename if the target name actually differs
	wantsRename := user.Name != existing.Name

	var wantsSettingsProfile bool
	var desiredProfile *string
	if user.SettingsProfile != "" && !existing.HasSettingProfile(user.SettingsProfile) {
		wantsSettingsProfile = true
		p := user.SettingsProfile
		desiredProfile = &p
	}

	wantsAuth := user.SSLCertificateCN != "" || user.PasswordSha256Hash != ""

	if !wantsRename && !wantsSettingsProfile && !wantsAuth {
		return existing, nil
	}

	q := querybuilder.NewAlterUser(existing.Name).WithCluster(clusterName)
	if wantsRename {
		q = q.RenameTo(&user.Name)
	}
	if wantsSettingsProfile {
		q = q.SetSettingsProfile(desiredProfile)
	}
	if user.SSLCertificateCN != "" {
		q = q.IdentifiedWithSSLCertCN(user.SSLCertificateCN)
	} else if user.PasswordSha256Hash != "" {
		q = q.Identified(querybuilder.IdentificationSHA256Hash, user.PasswordSha256Hash)
	}

	sql, err := q.Build()
	if err != nil {
		return nil, errors.WithMessage(err, "error building query")
	}
	if err = i.clickhouseClient.Exec(ctx, sql); err != nil {
		return nil, errors.WithMessage(err, "error running query")
	}
	return i.GetUserByName(ctx, user.Name, clusterName)
}
