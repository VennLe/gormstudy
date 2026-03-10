package gorm

import (
	"context"
	"database/sql"

	"gorm.io/gorm/clause"
	"gorm.io/gorm/schema"
)

// Dialector GORM 数据库方言适配器。
// GORM 作为通用 ORM，需要适配 MySQL、PostgreSQL、SQLite、MSSQL 等多种数据库，但不同数据库的
// SQL 语法不同（如字段类型、占位符、表名引号）；
// 迁移逻辑不同（如创建表、修改字段的语句）；
// 特性支持不同（如默认值、自增主键）。
// Dialector 接口的核心作用就是：为每种数据库定义「标准化的适配方法」，
// GORM 核心层只调用接口方法，不关心具体数据库的实现细节（典型的「依赖倒置原则」）。
type Dialector interface {
	// Name 返回数据库方言名称（如 "mysql"、"postgres"、"sqlite"）
	// 标识当前方言的名称，GORM 内部用这个名称区分不同数据库（如判断是否是 MySQL、是否支持某特性）。
	Name() string
	// Initialize 初始化方言（如验证连接、设置数据库特有配置）
	// 初始化方言（数据库连接后执行的初始化逻辑），比如：
	// 验证数据库版本；
	// 设置数据库特有配置（如 MySQL 的 sql_mode）；
	// 检查驱动兼容性；
	// 缓存数据库元数据。
	Initialize(*DB) error
	// Migrator 返回当前数据库的迁移器（负责建表/改字段等迁移操作）
	// 返回当前数据库的「迁移器」（Migrator 接口），负责建表、删表、修改字段等「自动迁移」操作。
	Migrator(db *DB) Migrator
	// DataTypeOf 将 GORM 模型字段转换为数据库对应的字段类型（如 string → varchar/TEXT）
	// 将 GORM 模型的字段（schema.Field）转换为数据库对应的字段类型字符串，是 ORM 「模型 → 数据库表」的核心映射逻辑。
	DataTypeOf(*schema.Field) string
	// DefaultValueOf 返回字段的默认值表达式（如 MySQL 的 CURRENT_TIMESTAMP vs PostgreSQL 的 now()）
	// 返回字段的默认值表达式（适配不同数据库的默认值语法）。
	DefaultValueOf(*schema.Field) clause.Expression
	// BindVarTo 将参数绑定为数据库支持的占位符（如 MySQL 的 ? vs PostgreSQL 的 $1）
	// 将查询参数绑定为数据库支持的占位符（解决不同数据库占位符格式差异）。
	BindVarTo(writer clause.Writer, stmt *Statement, v interface{})
	// QuoteTo 对表名/字段名进行引号包裹（如 MySQL 的 `user` vs PostgreSQL 的 "user"）
	// 对表名 / 字段名进行「引号包裹」（解决不同数据库的标识符引用语法差异）。
	QuoteTo(clause.Writer, string)
	// Explain 解析 SQL 和参数，生成带实际参数的可执行 SQL（用于日志/调试）
	// 将「带占位符的 SQL + 参数列表」解析为「带实际参数的完整 SQL」，用于日志打印、调试。
	Explain(sql string, vars ...interface{}) string
}

// Plugin GORM plugin interface
type Plugin interface {
	Name() string
	Initialize(*DB) error
}

type ParamsFilter interface {
	ParamsFilter(ctx context.Context, sql string, params ...interface{}) (string, []interface{})
}

// ConnPool db conns pool interface
type ConnPool interface {
	PrepareContext(ctx context.Context, query string) (*sql.Stmt, error)
	ExecContext(ctx context.Context, query string, args ...interface{}) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row
}

// SavePointerDialectorInterface save pointer interface
type SavePointerDialectorInterface interface {
	SavePoint(tx *DB, name string) error
	RollbackTo(tx *DB, name string) error
}

// TxBeginner tx beginner
type TxBeginner interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// ConnPoolBeginner conn pool beginner
type ConnPoolBeginner interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (ConnPool, error)
}

// TxCommitter tx committer
type TxCommitter interface {
	Commit() error
	Rollback() error
}

// Tx sql.Tx interface
type Tx interface {
	ConnPool
	TxCommitter
	StmtContext(ctx context.Context, stmt *sql.Stmt) *sql.Stmt
}

// Valuer gorm valuer interface
type Valuer interface {
	GormValue(context.Context, *DB) clause.Expr
}

// GetDBConnector SQL db connector
type GetDBConnector interface {
	GetDBConn() (*sql.DB, error)
}

// Rows rows interface
type Rows interface {
	Columns() ([]string, error)
	ColumnTypes() ([]*sql.ColumnType, error)
	Next() bool
	Scan(dest ...interface{}) error
	Err() error
	Close() error
}

type ErrorTranslator interface {
	Translate(err error) error
}
