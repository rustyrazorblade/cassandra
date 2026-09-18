/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

lexer grammar Lexer;

// Keywords are not lexed as individual rules.  The lexer matches an IDENT and the
// nextToken() override in Cql.g reclassifies it to the matching K_* token type using an
// allocation-free keyword table.  This keeps ~170 keyword rules out of the lexer ATN, so
// identifier lexing does not weigh every keyword at each character.
// When adding a new reserved keyword, add an entry to o.a.c.cql3.ReservedKeywords, to
// pylib/cqlshlib/cqlhandling.py::cql_keywords_reserved, and to the tokens{} block in Cql.g.
// When adding a new unreserved keyword, add an entry to unreserved keywords in Parser.g.

// The '-' prefixed NaN/Infinity keywords keep dedicated rules: they start with '-', not a
// letter, so they are never lexed as IDENT and cannot be reclassified.
K_NEGATIVE_NAN: '-' N A N;
K_NEGATIVE_INFINITY: '-' I N F I N I T Y;

// Case-insensitive alpha characters
fragment A: ('a'|'A');
fragment B: ('b'|'B');
fragment C: ('c'|'C');
fragment D: ('d'|'D');
fragment E: ('e'|'E');
fragment F: ('f'|'F');
fragment G: ('g'|'G');
fragment H: ('h'|'H');
fragment I: ('i'|'I');
fragment J: ('j'|'J');
fragment K: ('k'|'K');
fragment L: ('l'|'L');
fragment M: ('m'|'M');
fragment N: ('n'|'N');
fragment O: ('o'|'O');
fragment P: ('p'|'P');
fragment Q: ('q'|'Q');
fragment R: ('r'|'R');
fragment S: ('s'|'S');
fragment T: ('t'|'T');
fragment U: ('u'|'U');
fragment V: ('v'|'V');
fragment W: ('w'|'W');
fragment X: ('x'|'X');
fragment Y: ('y'|'Y');
fragment Z: ('z'|'Z');

STRING_LITERAL
    : (
        /* pg-style string literal */
        ( '$$' .*? '$$' )
        |
        /* conventional quoted string literal */
        ( '\'' ( ~'\'' | '\'' '\'' )* '\'' )
      )
      {
          String raw = getText();
          if (!raw.isEmpty() && raw.charAt(0) == '$')
              // pg-style: strip the leading and trailing '$$'
              setText(raw.substring(2, raw.length() - 2));
          else
              // conventional: strip the surrounding quotes and unescape doubled quotes
              setText(raw.substring(1, raw.length() - 1).replace("''", "'"));
      }
    ;

QUOTED_NAME
    : '"' ( ~'"' | '"' '"' )+ '"'
      { setText(getText().substring(1, getText().length() - 1).replace("\"\"", "\"")); }
    ;

EMPTY_QUOTED_NAME
    : '"' '"'
    ;

fragment DIGIT
    : '0'..'9'
    ;

fragment LETTER
    : ('A'..'Z' | 'a'..'z')
    ;

fragment HEX
    : ('A'..'F' | 'a'..'f' | '0'..'9')
    ;

fragment EXPONENT
    : E ('+' | '-')? DIGIT+
    ;

fragment DURATION_ISO_8601_PERIOD_DESIGNATORS
    : '-'? 'P' DIGIT+ 'Y' (DIGIT+ 'M')? (DIGIT+ 'D')?
    | '-'? 'P' DIGIT+ 'M' (DIGIT+ 'D')?
    | '-'? 'P' DIGIT+ 'D'
    ;

fragment DURATION_ISO_8601_TIME_DESIGNATORS
    : 'T' DIGIT+ 'H' (DIGIT+ 'M')? (DIGIT+ 'S')?
    | 'T' DIGIT+ 'M' (DIGIT+ 'S')?
    | 'T' DIGIT+ 'S'
    ;

fragment DURATION_ISO_8601_WEEK_PERIOD_DESIGNATOR
    : '-'? 'P' DIGIT+ 'W'
    ;

fragment DURATION_UNIT
    : Y
    | M O
    | W
    | D
    | H
    | M
    | S
    | M S
    | U S
    | '\u00B5' S
    | N S
    ;

INTEGER
    : '-'? DIGIT+
    ;

QMARK
    : '?'
    ;

RANGE
    : '..'
    ;

/*
 * FLOAT overlaps INTEGER and RANGE ('..').  ANTLR 4 resolves lexer ambiguity by
 * longest match, then rule order.  INTEGER is declared before FLOAT, so a bare
 * integer matches INTEGER.  The predicate stops FLOAT from eating the first dot
 * of a RANGE token, so an input like "1..3" tokenizes as INTEGER RANGE INTEGER.
 */
FLOAT
    : INTEGER ( { _input.LA(1) == '.' && _input.LA(2) != '.' }? '.' DIGIT* )? EXPONENT?
    ;

/*
 * This has to be before IDENT so it takes precendence over it.
 */
BOOLEAN
    : T R U E | F A L S E
    ;

DURATION
    : '-'? DIGIT+ DURATION_UNIT (DIGIT+ DURATION_UNIT)*
    | '-'? 'P' DIGIT DIGIT DIGIT DIGIT '-' DIGIT DIGIT '-' DIGIT DIGIT 'T' DIGIT DIGIT ':' DIGIT DIGIT ':' DIGIT DIGIT // ISO 8601 "alternative format"
    | '-'? 'P' DURATION_ISO_8601_TIME_DESIGNATORS
    | DURATION_ISO_8601_WEEK_PERIOD_DESIGNATOR
    | DURATION_ISO_8601_PERIOD_DESIGNATORS DURATION_ISO_8601_TIME_DESIGNATORS?
    ;

IDENT
    : LETTER (LETTER | DIGIT | '_')*
    ;

HEXNUMBER
    : '0' X HEX*
    ;

UUID
    : HEX HEX HEX HEX HEX HEX HEX HEX '-'
      HEX HEX HEX HEX '-'
      HEX HEX HEX HEX '-'
      HEX HEX HEX HEX '-'
      HEX HEX HEX HEX HEX HEX HEX HEX HEX HEX HEX HEX
    ;

WS
    : (' ' | '\t' | '\n' | '\r')+ -> channel(HIDDEN)
    ;

COMMENT
    : ('--' | '//') ~('\n'|'\r')* ('\n'|'\r')? -> channel(HIDDEN)
    ;

MULTILINE_COMMENT
    : '/*' .*? '*/' -> channel(HIDDEN)
    ;
