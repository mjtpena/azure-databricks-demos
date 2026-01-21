# GitHub CLI Quick Reference

Your project is now live on GitHub! Here's a quick reference for managing it via the command line.

## 📍 Repository Location
- **URL:** https://github.com/mjtpena/azdbx
- **SSH:** git@github.com:mjtpena/azdbx.git
- **HTTPS:** https://github.com/mjtpena/azdbx.git

## 🛠️ Common GitHub CLI Commands

### Repository Management

```bash
# View repository information
gh repo view mjtpena/azdbx

# Clone the repository
gh repo clone mjtpena/azdbx

# Edit repository settings
gh repo edit mjtpena/azdbx --description "New description"

# Add topics/tags
gh repo edit mjtpena/azdbx --add-topic azure --add-topic databricks --add-topic tutorials --add-topic infrastructure-as-code

# Enable/Disable features
gh repo edit mjtpena/azdbx --enable-discussions
gh repo edit mjtpena/azdbx --enable-wiki
```

### Issues Management

```bash
# Create a new issue
gh issue create

# List open issues
gh issue list

# View specific issue
gh issue view [ISSUE_NUMBER]

# Close an issue
gh issue close [ISSUE_NUMBER]

# Add label to issue
gh issue edit [ISSUE_NUMBER] --add-label "bug"

# Assign issue
gh issue edit [ISSUE_NUMBER] --assignee [USERNAME]
```

### Pull Requests

```bash
# Create a pull request
gh pr create --title "Add feature" --body "Description"

# List pull requests
gh pr list

# View pull request
gh pr view [PR_NUMBER]

# Check out a PR locally
gh pr checkout [PR_NUMBER]

# Merge a pull request
gh pr merge [PR_NUMBER]

# Review a pull request
gh pr review [PR_NUMBER] --approve
gh pr review [PR_NUMBER] --request-changes --body "Changes needed"
```

### Releases & Tags

```bash
# Create a release
gh release create v1.0.0 --title "Version 1.0.0" --notes "Release notes here"

# List releases
gh release list

# View release
gh release view v1.0.0

# Create a tag
git tag -a v1.0.0 -m "Release version 1.0.0"
git push origin v1.0.0
```

### Workflow & Actions

```bash
# List workflows
gh workflow list

# View workflow runs
gh run list

# View specific run
gh run view [RUN_ID]

# View logs
gh run view [RUN_ID] --log
```

### Authentication

```bash
# Check authentication status
gh auth status

# Login to GitHub
gh auth login

# Logout
gh auth logout
```

## 📝 Recommended GitHub Topics

Add these topics to help others discover your project:

```bash
gh repo edit mjtpena/azdbx \
  --add-topic azure \
  --add-topic databricks \
  --add-topic tutorials \
  --add-topic infrastructure-as-code \
  --add-topic terraform \
  --add-topic python \
  --add-topic azure-databricks \
  --add-topic cosmos-db \
  --add-topic adls-gen2 \
  --add-topic power-bi \
  --add-topic microsoft-fabric
```

## 🔄 Workflow for Contributors

### Setting Up Local Development

```bash
# Clone the repository
gh repo clone mjtpena/azdbx
cd azdbx

# Create a feature branch
git checkout -b feature/your-feature-name

# Make your changes
# ... edit files ...

# Stage and commit
git add .
git commit -m "Add your feature description"

# Push to GitHub
git push origin feature/your-feature-name

# Create a pull request
gh pr create --title "Your PR title" --body "PR description"
```

### Keeping Your Fork Updated

```bash
# Add upstream remote
git remote add upstream https://github.com/mjtpena/azdbx.git

# Fetch latest changes
git fetch upstream

# Rebase your branch
git rebase upstream/master

# Push to your fork
git push origin master --force
```

## 🔐 Security & Branch Protection

### Setting Up Branch Protection (via UI then verify via CLI)

After setting up in GitHub UI:

```bash
# List branch protections (view only via CLI)
gh repo view mjtpena/azdbx --json branchProtectionRules
```

### Recommended Branch Protection Rules

1. Require pull request reviews before merging (1-2 reviewers)
2. Require status checks to pass before merging
3. Dismiss stale pull request approvals when new commits are pushed
4. Require branches to be up to date before merging
5. Restrict who can push to matching branches

## 💡 Tips & Best Practices

### Before Pushing Code

```bash
# Check for uncommitted changes
git status

# See what you're about to push
git log origin/master..HEAD

# Verify no sensitive data
git diff --cached
```

### Managing Issues

- Use labels: `bug`, `enhancement`, `documentation`, `question`
- Use milestones to organize work
- Link PRs to issues: `Fixes #123` in PR description

### Release Management

```bash
# Create a semantic version tag
git tag -a v1.0.0 -m "Initial release"
git push origin v1.0.0

# Or use GitHub CLI
gh release create v1.0.0 --generate-notes
```

## 🚨 Emergency Commands

```bash
# Undo last commit (keep changes)
git reset --soft HEAD~1

# Undo last commit (discard changes)
git reset --hard HEAD~1

# Force push after rebase (use with caution!)
git push origin master --force

# List all your branches
git branch -a

# Delete a local branch
git branch -d branch-name

# Delete a remote branch
git push origin --delete branch-name
```

## 📚 Resources

- [GitHub CLI Documentation](https://cli.github.com/manual)
- [GitHub Docs](https://docs.github.com)
- [Git Documentation](https://git-scm.com/doc)
- [Conventional Commits](https://www.conventionalcommits.org/)

---

For more information about your project, see [PUBLICATION_SUMMARY.md](PUBLICATION_SUMMARY.md)
