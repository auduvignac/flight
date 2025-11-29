# ================================
# Latexmk configuration (no SVG)
# ================================

# Use pdflatex
$pdflatex = 'pdflatex -interaction=nonstopmode %O %S';

# Force PDF mode
$pdf_mode = 1;

# Bibliography engine (BibTeX)
$use_biber = 0;
$bibtex_use = 1;
$bibtex = 'bibtex %O %S';

# Files to clean when running: latexmk -c
$clean_ext = "aux bbl blg fdb_latexmk fls log out";
