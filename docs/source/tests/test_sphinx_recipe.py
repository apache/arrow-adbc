# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import ast
import io
import textwrap
from html.parser import HTMLParser
from pathlib import Path

from sphinx.application import Sphinx
from sphinx_recipe import parser


class _DropdownCodeExtractor(HTMLParser):
    """Collect text inside <pre> elements nested under <details> dropdowns."""

    def __init__(self) -> None:
        super().__init__()
        self._in_details = False
        self._in_pre = False
        self._current: list[str] = []
        self.blocks: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "details":
            self._in_details = True
        elif self._in_details and tag == "pre":
            self._in_pre = True
            self._current = []

    def handle_endtag(self, tag: str) -> None:
        if tag == "pre" and self._in_pre:
            self.blocks.append("".join(self._current))
            self._in_pre = False
        elif tag == "details":
            self._in_details = False

    def handle_data(self, data: str) -> None:
        if self._in_pre:
            self._current.append(data)


def test_parse_full_source_strips_prose_and_output_preserves_formatting() -> None:
    source = textwrap.dedent(
        """\
        # License header ignored

        # RECIPE STARTS HERE

        #: Intro prose.

        import os


        #: Helper function prose.

        def greet(name: str) -> None:
            # Keep normal code comments
            print(f"hello {name}")
            # Output:
            # hello world
            # Standard Error:
            # warning


        #: Run the helper.
        greet("world")

        #: Trailing prose.
        """
    )
    syntax = parser.LANGUAGES[".py"]
    parsed = parser.parse_recipe_to_fragments(io.StringIO(source), syntax=syntax)

    assert parsed.full_source == [
        "import os",
        "",
        "",
        "def greet(name: str) -> None:",
        "    # Keep normal code comments",
        '    print(f"hello {name}")',
        "",
        'greet("world")',
    ]

    rest = parser.parse_recipe_to_rest(
        io.StringIO(source),
        filename="example.py",
        rel_filename="example.py",
        syntax=syntax,
    )
    dropdown_idx = rest.index(".. dropdown:: Full source")
    stderr_idx = rest.index("   :caption: stderr")
    assert dropdown_idx > stderr_idx
    assert rest[dropdown_idx:] == [
        ".. dropdown:: Full source",
        "",
        "    .. code-block:: python",
        "",
        "        import os",
        "",
        "",
        "        def greet(name: str) -> None:",
        "            # Keep normal code comments",
        '            print(f"hello {name}")',
        "",
        '        greet("world")',
        "",
    ]


def test_parse_full_source_cpp_adjacent_code_and_prose() -> None:
    source = textwrap.dedent(
        """\
        // License
        // RECIPE STARTS HERE

        /// Basic Example
        /// =============

        #include <iostream>

        int main() {
          /// First statement.
          int x = 1;
          /// Second statement.
          std::cout << x << std::endl;
          // Output: 1
          return 0;
        }
        """
    )
    syntax = parser.LANGUAGES[".cc"]
    parsed = parser.parse_recipe_to_fragments(io.StringIO(source), syntax=syntax)

    assert parsed.full_source == [
        "#include <iostream>",
        "",
        "int main() {",
        "  int x = 1;",
        "  std::cout << x << std::endl;",
        "  return 0;",
        "}",
    ]
    assert parsed.stdout == ["1"]

    rest = parser.parse_recipe_to_rest(
        io.StringIO(source),
        filename="example.cc",
        rel_filename="example.cc",
        syntax=syntax,
    )
    assert ".. dropdown:: Full source" in rest
    assert "    .. code-block:: cpp" in rest


def test_single_code_block_omits_full_source_dropdown() -> None:
    source = textwrap.dedent(
        """\
        # RECIPE STARTS HERE
        #: Single block recipe.

        x = 1
        print(x)
        # Output: 1
        y = 2
        """
    )
    syntax = parser.LANGUAGES[".py"]
    parsed = parser.parse_recipe_to_fragments(io.StringIO(source), syntax=syntax)
    assert parsed.full_source == ["x = 1", "print(x)", "y = 2"]

    rest = parser.parse_recipe_to_rest(
        io.StringIO(source),
        filename="single.py",
        rel_filename="single.py",
        syntax=syntax,
    )
    assert ".. dropdown:: Full source" not in rest


def test_prose_only_recipe_omits_full_source_dropdown() -> None:
    source = textwrap.dedent(
        """\
        # RECIPE STARTS HERE
        #: Only prose here.
        """
    )
    syntax = parser.LANGUAGES[".py"]
    parsed = parser.parse_recipe_to_fragments(io.StringIO(source), syntax=syntax)
    assert parsed.full_source == []

    rest = parser.parse_recipe_to_rest(
        io.StringIO(source),
        filename="prose_only.py",
        rel_filename="prose_only.py",
        syntax=syntax,
    )
    assert ".. dropdown:: Full source" not in rest


def test_sphinx_build_renders_full_source_dropdown(tmp_path: Path) -> None:
    src = tmp_path / "src"
    out = tmp_path / "out"
    doctree = tmp_path / "doctree"
    src.mkdir()

    # Only sphinx_recipe is configured to verify it activates sphinx_design itself.
    (src / "conf.py").write_text('extensions = ["sphinx_recipe"]\n')

    (src / "sample.py").write_text(
        textwrap.dedent(
            """\
            # License
            # RECIPE STARTS HERE

            #: First step.

            x = 1

            #: Second step.

            if x:
                print(x)
                # Output: 1
            """
        )
    )
    (src / "sample.go").write_text(
        "// RECIPE STARTS HERE\n"
        "/// Package header.\n"
        "package main\n\n"
        "/// Main body.\n"
        "func main() {\n"
        "\tif true {\n"
        '\t\tprintln("ok")\n'
        "\t}\n"
        "}\n"
    )
    (src / "single.py").write_text("# RECIPE STARTS HERE\n#: Just one block.\nx = 42\n")
    (src / "index.rst").write_text(
        textwrap.dedent(
            """\
            Test Recipes
            ============

            Python
            ------

            .. recipe:: sample.py

            Tabs
            ----

            .. tab-set::

               .. tab-item:: Go

                  .. recipe:: sample.go

            Single
            ------

            .. recipe:: single.py
            """
        )
    )

    app = Sphinx(
        srcdir=str(src),
        confdir=str(src),
        outdir=str(out),
        doctreedir=str(doctree),
        buildername="html",
        warningiserror=True,
    )
    app.config.nitpicky = True
    app.build()

    html = (out / "index.html").read_text()
    extractor = _DropdownCodeExtractor()
    extractor.feed(html)

    assert len(extractor.blocks) == 2

    py_code = extractor.blocks[0]
    ast.parse(py_code)
    assert py_code == "x = 1\n\nif x:\n    print(x)\n"

    go_code = extractor.blocks[1]
    assert go_code == (
        'package main\n\nfunc main() {\n\tif true {\n\t\tprintln("ok")\n\t}\n}\n'
    )
