package model

// Article is a table model.
type Article struct {
	ID    string
	Title string
}

// ArticleVersioned is a versioned table model.
type ArticleVersioned struct {
	ID       string
	Revision int
}
