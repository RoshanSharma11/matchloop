package matcher

import (
	"github.com/RoshanSharma11/matchloop/internal/book"
	"github.com/RoshanSharma11/matchloop/pkg/matchloop"
)

type Matcher interface {
	Match(b *book.Book) []matchloop.Match
}
