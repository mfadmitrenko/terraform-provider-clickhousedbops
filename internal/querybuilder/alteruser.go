package querybuilder

import (
	"strings"

	"github.com/pingcap/errors"
)

// AlterUserQueryBuilder is an interface to build ALTER USER SQL queries (already interpolated).
type AlterUserQueryBuilder interface {
	QueryBuilder
	RenameTo(newName *string) AlterUserQueryBuilder
	DropSettingsProfile(profileName *string) AlterUserQueryBuilder
	AddSettingsProfile(profileName *string) AlterUserQueryBuilder
	WithCluster(clusterName *string) AlterUserQueryBuilder
	IfExists() AlterUserQueryBuilder
	SetSettingsProfile(profileName *string) AlterUserQueryBuilder
	// Identified and IdentifiedWithSSLCertCN replace the authentication method of the user.
	Identified(with Identification, by string) AlterUserQueryBuilder
	IdentifiedWithSSLCertCN(cn string) AlterUserQueryBuilder
	// SetDefaultRoles replaces the whole list of default roles. An empty list means no default roles.
	SetDefaultRoles(roleNames []string) AlterUserQueryBuilder
}

type alterUserQueryBuilder struct {
	resourceName       string
	oldSettingsProfile *string
	newSettingsProfile *string
	newName            *string
	clusterName        *string
	setSettingsProfile *string
	identified         string
	setDefaultRoles    bool
	defaultRoles       []string
	ifExists           bool
}

func NewAlterUser(resourceName string) AlterUserQueryBuilder {
	return &alterUserQueryBuilder{
		resourceName: resourceName,
	}
}

func (q *alterUserQueryBuilder) IfExists() AlterUserQueryBuilder {
	q.ifExists = true
	return q
}

func (q *alterUserQueryBuilder) SetSettingsProfile(profileName *string) AlterUserQueryBuilder {
	q.setSettingsProfile = profileName
	return q
}

func (q *alterUserQueryBuilder) Identified(with Identification, by string) AlterUserQueryBuilder {
	q.identified = identifiedWith(with, by)
	return q
}

func (q *alterUserQueryBuilder) IdentifiedWithSSLCertCN(cn string) AlterUserQueryBuilder {
	q.identified = identifiedWithSSLCertCN(cn)
	return q
}

func (q *alterUserQueryBuilder) SetDefaultRoles(roleNames []string) AlterUserQueryBuilder {
	q.setDefaultRoles = true
	q.defaultRoles = roleNames
	return q
}

func (q *alterUserQueryBuilder) RenameTo(newName *string) AlterUserQueryBuilder {
	q.newName = newName

	return q
}

func (q *alterUserQueryBuilder) DropSettingsProfile(profileName *string) AlterUserQueryBuilder {
	q.oldSettingsProfile = profileName
	return q
}

func (q *alterUserQueryBuilder) AddSettingsProfile(profileName *string) AlterUserQueryBuilder {
	q.newSettingsProfile = profileName
	return q
}

func (q *alterUserQueryBuilder) WithCluster(clusterName *string) AlterUserQueryBuilder {
	q.clusterName = clusterName
	return q
}

func (q *alterUserQueryBuilder) Build() (string, error) {
	if q.resourceName == "" {
		return "", errors.New("resourceName cannot be empty for ALTER USER queries")
	}

	anyChanges := false
	tokens := []string{"ALTER", "USER"}

	if q.ifExists {
		tokens = append(tokens, "IF", "EXISTS")
	}

	tokens = append(tokens, backtick(q.resourceName))

	if q.newName != nil && *q.newName != q.resourceName {
		anyChanges = true
		tokens = append(tokens, "RENAME", "TO", backtick(*q.newName))
	}

	// ON CLUSTER must come right after the object name
	if q.clusterName != nil {
		tokens = append(tokens, "ON", "CLUSTER", quote(*q.clusterName))
	}

	if q.identified != "" {
		anyChanges = true
		tokens = append(tokens, q.identified)
	}

	if q.setSettingsProfile != nil {
		anyChanges = true
		tokens = append(tokens, "SETTINGS", "PROFILE", quote(*q.setSettingsProfile))
	} else {
		if q.oldSettingsProfile != nil && (q.newSettingsProfile == nil || *q.oldSettingsProfile != *q.newSettingsProfile) {
			anyChanges = true
			tokens = append(tokens, "DROP", "PROFILES", quote(*q.oldSettingsProfile))
		}
		if q.newSettingsProfile != nil && (q.oldSettingsProfile == nil || *q.newSettingsProfile != *q.oldSettingsProfile) {
			anyChanges = true
			tokens = append(tokens, "ADD", "PROFILES", quote(*q.newSettingsProfile))
		}
	}

	if q.setDefaultRoles {
		anyChanges = true
		roles := "NONE"
		if len(q.defaultRoles) > 0 {
			roles = strings.Join(backtickAll(q.defaultRoles), ", ")
		}
		tokens = append(tokens, "DEFAULT", "ROLE", roles)
	}

	if !anyChanges {
		return "", errors.New("no change to be made")
	}

	return strings.Join(tokens, " ") + ";", nil
}
