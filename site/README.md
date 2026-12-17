# Since documentation site

This folder is a GitHub Pages site built with Jekyll and the just-the-docs theme. Everything here is under `site/`.

## Preview on your computer

1. Install a current Ruby. The Ruby that comes with macOS is too old for Jekyll 4. With Homebrew:

   ```sh
   brew install ruby
   ```

   At the end Homebrew prints two lines that put its Ruby first on your path (they mention `/opt/homebrew/opt/ruby/bin`). Run them, then open a new terminal. `ruby -v` should print 3.x.

2. From this folder:

   ```sh
   gem install bundler
   bundle install
   bundle exec jekyll serve
   ```

3. Open `http://localhost:4000` in a browser. Jekyll rebuilds when you save a file.

## Publish with GitHub Pages

GitHub's "Deploy from a branch" option only offers the repository root or a folder named `docs`. It cannot use a folder named `site`, and this repository's `docs` folder holds other documents. So publish with a GitHub Actions workflow that builds the `site` folder:

1. In the repository on GitHub, open **Settings**, then **Pages**. Under **Build and deployment**, set **Source** to **GitHub Actions**.
2. The workflow is already in the repository: `.github/workflows/pages.yml`. It runs when `site/` changes on `main`, and can be started by hand from the **Actions** tab.

3. The **Actions** tab shows the run. When it is green, **Settings**, **Pages** shows the site's address.

Note: this workflow was written from GitHub's standard Pages actions and has not been run. Watch the first run. If your repository is private, GitHub Pages for private repositories needs a paid GitHub plan.

## Check the links

Every internal link uses `{% link ... %}`, so Jekyll stops the build when a target page is missing.
