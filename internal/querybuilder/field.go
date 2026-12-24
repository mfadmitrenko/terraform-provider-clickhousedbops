package querybuilder

import (
	"fmt"
)

type Field interface {
	ToString() Field
	ToJSONString() Field
	SQLDef() string
}

type field struct {
	name string
	// function is the optional conversion function applied to the field.
	function string
}

func NewField(name string) Field {
	return &field{
		name: name,
	}
}

func (f *field) ToString() Field {
	f.function = "toString"
	return f
}

func (f *field) ToJSONString() Field {
	f.function = "toJSONString"
	return f
}

func (f *field) SQLDef() string {
	if f.function != "" {
		return fmt.Sprintf("%s(%s) AS %s", f.function, backtick(f.name), backtick(f.name))
	}
	return backtick(f.name)
}
