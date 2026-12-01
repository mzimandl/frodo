// Copyright 2026 Martin Zimandl <martin.zimandl@gmail.com>
// Copyright 2026 Institute of the Czech National Corpus,
// Faculty of Arts, Charles University
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lex

import (
	"frodo/dictionary"
	"testing"

	"github.com/stretchr/testify/assert"
)

var (
	basicCorpus = corpusFeatures{
		ID:      "basic",
		Attrs:   []string{"word", "lemma", "sublemma", "tag"},
		Structs: []string{"doc", "s"},
	}
	syntaxCorpus = corpusFeatures{
		ID:      "syntax",
		Attrs:   []string{"word", "sword", "lemma", "sublemma", "tag", "afun", "p_lemma", "p_sublemma"},
		Structs: []string{"doc", "s"},
	}
	syntaxLemmaCorpus = corpusFeatures{
		ID:      "syntaxLemma",
		Attrs:   []string{"word", "sword", "lemma", "tag", "afun", "p_lemma"},
		Structs: []string{"doc", "s"},
	}
	lemmaCorpus = corpusFeatures{
		ID:      "lemma",
		Attrs:   []string{"word", "lemma", "tag"},
		Structs: []string{"doc", "s"},
	}
	verbformCorpus = corpusFeatures{
		ID:    "verbform",
		Attrs: []string{"word", "lemma", "sublemma", "tag", "verbform"},
	}
)

func TestCorpusPosSet(t *testing.T) {
	assert.Equal(t, "DTIJC", corpusPosSet(LexKey{Lemma: "jen", Pos: PosDTIJ}))
	assert.Equal(t, "DTIJCR", corpusPosSet(LexKey{Lemma: "kromě", Pos: PosDTIJCR}))
	assert.Equal(t, "DTIJC", corpusPosSet(LexKey{Lemma: "už", Pos: PosAdv}))
	assert.Equal(t, "DTIJCR", corpusPosSet(LexKey{Lemma: "v", Pos: PosPrep}))
	assert.Equal(t, "NAF", corpusPosSet(LexKey{Lemma: "bossa", Pos: PosNoun, Uninflected: UninflectedTrue}))
	assert.Equal(t, "NAF", corpusPosSet(LexKey{Lemma: "fajn", Pos: PosAdj, Uninflected: UninflectedTrue}))
	assert.Equal(t, "NC", corpusPosSet(LexKey{Lemma: "tisíc", Pos: "NC"}))
	assert.Equal(t, "N", corpusPosSet(LexKey{Lemma: "město", Pos: PosNoun}))
	assert.Equal(t, "DTIJCN", corpusPosSet(LexKey{Lemma: "dusno", Pos: PosAdv}))
	assert.Equal(t, "NAFD", corpusPosSet(LexKey{Lemma: "bílo", Pos: PosNoun, Uninflected: UninflectedTrue}))
	assert.Equal(t, "V", corpusPosSet(LexKey{Lemma: "dělat", Pos: PosVerb}))
}

func TestLexItemQuery(t *testing.T) {
	query := lexItemQuery(
		LexItem{Key: LexKey{Lemma: "žena", Pos: PosNoun, Gender: GenderFem}},
		LemmatizedTerm{},
	)
	assert.Equal(t, cqlQuery{Tokens: []cqlToken{{Lemma: "žena", Sublemma: "žena", Pos: "N", Gender: "F"}}}, query)

	query = lexItemQuery(
		LexItem{Key: LexKey{Lemma: "fajn", Pos: PosAdj, Uninflected: UninflectedTrue}},
		LemmatizedTerm{},
	)
	assert.Equal(t, cqlQuery{Tokens: []cqlToken{{Lemma: "fajn", Sublemma: "fajn", Pos: "NAF", Word: "fajn"}}}, query)

	query = lexItemQuery(
		LexItem{Key: LexKey{Lemma: "smát se", Pos: PosVerb}},
		LemmatizedTerm{Term: "smát se", Lemma: "smát se", Sublemma: "smát se"},
	)
	assert.Equal(t, cqlQuery{Tokens: []cqlToken{{Lemma: "smát", Sublemma: "smát", Pos: "V"}}, Reflexive: "se"}, query)

	query = lexItemQuery(
		LexItem{Key: LexKey{Lemma: "po anglicku", Pos: PosAdv}},
		LemmatizedTerm{Term: "po anglicku", Lemma: "po anglicky", Sublemma: "po anglicku"},
	)
	assert.Equal(t, cqlQuery{Tokens: []cqlToken{
		{Lemma: "po", Sublemma: "po"},
		{Lemma: "anglicky", Sublemma: "anglicku"},
	}}, query)

	query = lexItemQuery(
		LexItem{Key: LexKey{Lemma: "bossa nova", Pos: PosNoun, Uninflected: UninflectedTrue}},
		LemmatizedTerm{Term: "bossa nova", Lemma: "bossa nova", Sublemma: "bossa nova"},
	)
	assert.Equal(t, cqlQuery{Tokens: []cqlToken{
		{Lemma: "bossa", Sublemma: "bossa", Word: "bossa"},
		{Lemma: "nova", Sublemma: "nova", Word: "nova"},
	}}, query)
}

func TestLexItemQueryMissingLemmatization(t *testing.T) {
	query := lexItemQuery(LexItem{Key: LexKey{Lemma: "do čista", Pos: PosAdv}}, LemmatizedTerm{})
	assert.Equal(t, cqlQuery{Tokens: []cqlToken{
		{Lemma: "do", Sublemma: "do"},
		{Lemma: "čista", Sublemma: "čista"},
	}}, query)
}

func TestCorpusEntryQuery(t *testing.T) {
	query := corpusEntryQuery(dictionary.Lemma{
		Lemma:     "pes",
		PoS:       "N",
		TagKey:    "N-Y------------",
		Sublemmas: []dictionary.Sublemma{{Value: "pes"}},
	})
	assert.Equal(t, cqlQuery{Tokens: []cqlToken{{Lemma: "pes", Sublemma: "pes", Pos: "N", Gender: "Y"}}}, query)
}

func TestTokenCQL(t *testing.T) {
	token := cqlToken{Lemma: "pes", Sublemma: "pes", Pos: "N", Gender: "Y"}
	assert.Equal(t, `[lemma=="pes" & sublemma=="pes" & tag="N.[MI].*"]`, tokenCQL(basicCorpus, token))
	assert.Equal(t, `[lemma=="pes" & tag="N.[MI].*"]`, tokenCQL(lemmaCorpus, token))

	token = cqlToken{Lemma: "už", Sublemma: "už", Pos: "DT"}
	assert.Equal(t, `[lemma=="už" & tag="[DT].*"]`, tokenCQL(lemmaCorpus, token))

	token = cqlToken{Lemma: "fajn", Sublemma: "fajn", Pos: "AF", Word: "fajn"}
	assert.Equal(t, `[word=="fajn" & tag="[AF].*"]`, tokenCQL(basicCorpus, token))

	token = cqlToken{Lemma: `a"b`, Sublemma: `a"b`}
	assert.Equal(t, `[lemma=="a\"b"]`, tokenCQL(corpusFeatures{Attrs: []string{"lemma"}}, token))
}

func TestQueryCQLSequence(t *testing.T) {
	query := cqlQuery{Tokens: []cqlToken{
		{Lemma: "po", Sublemma: "po"},
		{Lemma: "anglicky", Sublemma: "anglicku"},
	}}
	assert.Equal(t, `[lemma=="po"][lemma=="anglicky"]`, queryCQL(lemmaCorpus, query))
	assert.Equal(
		t,
		`[lemma=="po" & sublemma=="po"][lemma=="anglicky" & sublemma=="anglicku"]`,
		queryCQL(basicCorpus, query),
	)
}

func TestQueryCQLReflexive(t *testing.T) {
	query := cqlQuery{Tokens: []cqlToken{{Lemma: "brousit", Sublemma: "brousit", Pos: "V"}}, Reflexive: "si"}
	assert.Equal(
		t,
		`[lemma=="brousit" & sublemma=="brousit" & tag="V.*" & verbform=".+_sis?|.+_sis?_.+"]`,
		queryCQL(verbformCorpus, query),
	)
	assert.Equal(
		t,
		`(meet [lemma=="brousit" & sublemma=="brousit" & tag="V.*"] `+
			`[sword=="si" & afun="Aux." & p_sublemma=="brousit"] -10 10) within <s/>`,
		queryCQL(syntaxCorpus, query),
	)
	assert.Equal(
		t,
		`(meet [lemma=="brousit" & tag="V.*"] [sword=="si" & afun="Aux." & p_lemma=="brousit"] -10 10) within <s/>`,
		queryCQL(syntaxLemmaCorpus, query),
	)
	assert.Equal(
		t,
		`(meet [lemma=="brousit" & tag="V.*"] [word=="si" & tag="P7.*"] -10 10) within <s/>`,
		queryCQL(lemmaCorpus, query),
	)
}
