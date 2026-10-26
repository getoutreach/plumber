package entity

// Article is a domain entity.
type Article struct {
	ID    string
	Title string
}

// Filter_Article filters articles.
type Filter_Article struct { //nolint:revive // Why: mirrors generated naming
	Title string
}
