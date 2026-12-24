package querybuilder

import (
	"testing"
)

func Test_field_SQLDef(t *testing.T) {
	tests := []struct {
		name      string
		fieldName string
		function  string
		want      string
	}{
		{
			name:      "Simple field",
			fieldName: "field1",
			function:  "",
			want:      "`field1`",
		},
		{
			name:      "Field name with backtick",
			fieldName: "fie`ld1",
			function:  "",
			want:      "`fie\\`ld1`",
		},
		{
			name:      "Simple field with toString",
			fieldName: "field1",
			function:  "toString",
			want:      "toString(`field1`) AS `field1`",
		},
		{
			name:      "Field name with backtick and toString",
			fieldName: "fie`ld1",
			function:  "toString",
			want:      "toString(`fie\\`ld1`) AS `fie\\`ld1`",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := &field{
				name:     tt.fieldName,
				function: tt.function,
			}
			if got := f.SQLDef(); got != tt.want {
				t.Errorf("SQLDef() = %v, want %v", got, tt.want)
			}
		})
	}
}
