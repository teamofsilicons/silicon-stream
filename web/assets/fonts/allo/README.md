# Allo

Silicon Accounts' face (Josh Puckett, SIL OFL 1.1, `OFL.txt`), cut from the 492 KB `AlloVariable.woff2` in the
silicon-accounts repository (`web/assets/fonts/allo`) to what this site sets: weights 400 to 600, roundness 20, every
optical size.

- `allo-latin.woff2` (72 KB): Latin, punctuation and arrows. Preloaded on every page.
- `allo-latin-ext.woff2`: accented letters U+0100 to U+017F. A browser fetches it only when a page shows one.

To cut them again, with FontTools and Brotli installed (swap the code points for `range(0x100, 0x180)` for the second):

```python
from fontTools import subset
from fontTools.ttLib import TTFont
from fontTools.varLib.instancer import instantiateVariableFont

font = TTFont("AlloVariable.woff2")
options = subset.Options()
options.hinting = False
options.layout_features = ["kern", "liga", "calt", "tnum", "mark", "mkmk", "ccmp", "locl"]
cut = subset.Subsetter(options)
cut.populate(unicodes=[*range(0x20, 0x7F), *range(0xA0, 0x100), 0x2C6, 0x2DC, *range(0x2010, 0x2028), 0x202F, 0x2030,
                       0x2039, 0x203A, 0x2044, 0x20AC, 0x2122, *range(0x2190, 0x219A), 0x2212, 0x2318])
cut.subset(font)
font = instantiateVariableFont(font, {"ROND": 20, "wght": (400, 600)})
font.flavor = "woff2"
font.save("allo-latin.woff2")
```
