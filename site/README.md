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
2. Add a file named `.github/workflows/pages.yml` to the repository (outside this folder) with this content, and change the branch name to the branch that holds `site/`:

   ```yaml
   name: pages
   on:
     push:
       branches: [docs/site]
       paths: ["site/**"]
     workflow_dispatch:
   permissions:
     contents: read
     pages: write
     id-token: write
   concurrency:
     group: pages
     cancel-in-progress: true
   jobs:
     build:
       runs-on: ubuntu-latest
       steps:
         - uses: actions/checkout@v4
         - uses: actions/configure-pages@v5
         - uses: actions/jekyll-build-pages@v1
           with:
             source: ./site
             destination: ./_site
         - uses: actions/upload-pages-artifact@v3
     deploy:
       needs: build
       runs-on: ubuntu-latest
       environment:
         name: github-pages
         url: ${{ steps.deployment.outputs.page_url }}
       steps:
         - id: deployment
           uses: actions/deploy-pages@v4
   ```

3. Push. The **Actions** tab shows the run. When it is green, **Settings**, **Pages** shows the site's address.

Note: this workflow was written from GitHub's standard Pages actions and has not been run. Watch the first run. If your repository is private, GitHub Pages for private repositories needs a paid GitHub plan.

## Check the links

Every internal link uses `{% link ... %}`, so Jekyll stops the build when a target page is missing.
