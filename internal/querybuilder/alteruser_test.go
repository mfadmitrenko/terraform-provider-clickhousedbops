package querybuilder

import (
	"testing"
)

func Test_alterUserQueryBuilder_Build(t *testing.T) {
	tests := []struct {
		name               string
		oldSettingsProfile *string
		newSettingsProfile *string
		setSettingsProfile *string
		newName            *string
		clusterName        *string
		want               string
		wantErr            bool
	}{
		{
			name:    "Change name",
			newName: strPtr("test"),
			want:    "ALTER USER `foo` RENAME TO `test`;",
			wantErr: false,
		},
		{
			name:        "Change name on cluster",
			newName:     strPtr("test"),
			clusterName: strPtr("cluster1"),
			want:        "ALTER USER `foo` RENAME TO `test` ON CLUSTER 'cluster1';",
			wantErr:     false,
		},
		{
			name:               "Add profile",
			newSettingsProfile: strPtr("profile1"),
			want:               "ALTER USER `foo` ADD PROFILES 'profile1';",
			wantErr:            false,
		},
		{
			name:               "Replace profile",
			newSettingsProfile: strPtr("profile1"),
			oldSettingsProfile: strPtr("old"),
			want:               "ALTER USER `foo` DROP PROFILES 'old' ADD PROFILES 'profile1';",
			wantErr:            false,
		},
		{
			name:               "Add profile on cluster",
			newSettingsProfile: strPtr("profile1"),
			clusterName:        strPtr("cluster1"),
			want:               "ALTER USER `foo` ON CLUSTER 'cluster1' ADD PROFILES 'profile1';",
			wantErr:            false,
		},
		{
			name:               "Replace profile on cluster",
			newSettingsProfile: strPtr("profile1"),
			oldSettingsProfile: strPtr("old"),
			clusterName:        strPtr("cluster1"),
			want:               "ALTER USER `foo` ON CLUSTER 'cluster1' DROP PROFILES 'old' ADD PROFILES 'profile1';",
			wantErr:            false,
		},
		{
			name:    "No profile set",
			want:    "",
			wantErr: true,
		},
		{
			name:               "Same profile set",
			newSettingsProfile: strPtr("profile1"),
			oldSettingsProfile: strPtr("profile1"),
			want:               "",
			wantErr:            true,
		},
		{
			name:    "Same username set",
			newName: strPtr("foo"),
			want:    "",
			wantErr: true,
		},
		{
			name:               "Set profile legacy syntax",
			setSettingsProfile: strPtr("legacy"),
			want:               "ALTER USER `foo` SETTINGS PROFILE 'legacy';",
			wantErr:            false,
		},
		{
			name:               "Set profile legacy syntax on cluster",
			setSettingsProfile: strPtr("legacy"),
			clusterName:        strPtr("cluster1"),
			want:               "ALTER USER `foo` ON CLUSTER 'cluster1' SETTINGS PROFILE 'legacy';",
			wantErr:            false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q := &alterUserQueryBuilder{
				resourceName:       "foo",
				oldSettingsProfile: tt.oldSettingsProfile,
				newSettingsProfile: tt.newSettingsProfile,
				setSettingsProfile: tt.setSettingsProfile,
				newName:            tt.newName,
				clusterName:        tt.clusterName,
			}
			got, err := q.Build()
			if (err != nil) != tt.wantErr {
				t.Errorf("Build() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("Build() got = %v, want %v", got, tt.want)
			}
		})
	}
}

func Test_alterUserQueryBuilder_SetDefaultRoles(t *testing.T) {
	tests := []struct {
		name        string
		roles       []string
		clusterName *string
		want        string
	}{
		{
			name:  "Escapes role names",
			roles: []string{"role1", "ro`le2"},
			want:  "ALTER USER `foo` DEFAULT ROLE `role1`, `ro\\`le2`;",
		},
		{
			name:        "On cluster",
			roles:       []string{"role1"},
			clusterName: strPtr("my-cluster"),
			want:        "ALTER USER `foo` ON CLUSTER 'my-cluster' DEFAULT ROLE `role1`;",
		},
		{
			name: "No roles",
			want: "ALTER USER `foo` DEFAULT ROLE NONE;",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NewAlterUser("foo").WithCluster(tt.clusterName).SetDefaultRoles(tt.roles).Build()
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("Build() got = %v, want %v", got, tt.want)
			}
		})
	}
}

func Test_alterUserQueryBuilder_Identified(t *testing.T) {
	tests := []struct {
		name string
		q    AlterUserQueryBuilder
		want string
	}{
		{
			name: "SSL certificate with rename on cluster",
			q:    NewAlterUser("foo").RenameTo(strPtr("bar")).WithCluster(strPtr("cluster1")).IdentifiedWithSSLCertCN("cn"),
			want: "ALTER USER `foo` RENAME TO `bar` ON CLUSTER 'cluster1' IDENTIFIED WITH ssl_certificate CN 'cn';",
		},
		{
			name: "Password with settings profile",
			q:    NewAlterUser("foo").Identified(IdentificationSHA256Hash, "abc").SetSettingsProfile(strPtr("p")),
			want: "ALTER USER `foo` IDENTIFIED WITH sha256_hash BY 'abc' SETTINGS PROFILE 'p';",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.q.Build()
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("Build() got = %v, want %v", got, tt.want)
			}
		})
	}
}
